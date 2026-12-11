import unittest
from pathlib import Path

from auto_candidates import discover
from project_benchmark import index_definition, load_config, parse_read_policy
from scenarios import benchmark_rounds, evaluate_scenario


ROOT = Path(__file__).resolve().parents[1]


class ProjectConfigTests(unittest.TestCase):
    def test_example_resolves_snapshot_and_keeps_operation_order(self):
        snapshot, definitions, configurations, profiles = load_config(
            ROOT / "examples" / "project.json"
        )
        self.assertEqual(snapshot, ROOT / "examples" / "project.sql")
        self.assertEqual(configurations[0], ())
        self.assertEqual(len(definitions), 2)
        self.assertEqual(
            [label for label, _ in profiles["Частая запись"]],
            ["insert_new", "update_state", "select_recent"],
        )

    def test_index_definition_quotes_identifiers(self):
        definition = index_definition({
            "schema": "Demo",
            "table": 'order"items',
            "columns": ["Created At", "id"],
        })
        self.assertEqual(
            definition, 'ON "Demo"."order""items" USING btree ("Created At", "id")'
        )

    def test_read_budget_is_parsed_for_a_present_query(self):
        self.assertEqual(
            parse_read_policy(["select_recent=2.5"], {"select_recent"}),
            {"select_recent": 2.5},
        )
        with self.assertRaises(ValueError):
            parse_read_policy(["select_other=2.5"], {"select_recent"})


class CandidateTests(unittest.TestCase):
    def test_discover_resolves_filters_and_sort_keys(self):
        plan = {
            "Sort Key": ["b.book_date DESC"],
            "Plans": [{
                "Schema": "bookings", "Relation Name": "bookings", "Alias": "b",
                "Filter": "(b.book_date >= '2025-01-01'::date)",
            }],
        }
        date = ("bookings", "bookings", "book_date")
        filters, sorts = discover(plan, {date: {}})
        self.assertEqual(filters, {date: {">="}})
        self.assertEqual(sorts, {date})


class BenchmarkTests(unittest.TestCase):
    operations = [("select_recent", "SELECT 1"), ("update_dates", "UPDATE bookings")]
    configurations = [(), ("by_date",)]

    def evaluate(self, timings, **options):
        samples = [
            {"config": config, "round": round_number, "operation": label, "ms": elapsed}
            for config, runs in enumerate(timings)
            for round_number, values in enumerate(runs, 1)
            for (label, _), elapsed in zip(self.operations, values)
        ]
        return evaluate_scenario(
            samples, self.configurations, len(timings[0]), None, self.operations, **options
        )

    def test_median_is_computed_from_full_rounds(self):
        result = self.evaluate([[(10, 9), (8, 1), (12, 2)], [(1, 15), (1, 15), (1, 15)]])
        self.assertEqual(result["measurements"][0]["total"], 14)
        self.assertEqual(result["measurements"][0]["total_range"], [9, 19])
        self.assertEqual(result["selected"], 0)

    def test_read_budget_can_change_the_recommendation(self):
        result = self.evaluate([[(10, 5)], [(1, 20)]], read_budgets={"select_recent": 5})
        self.assertEqual(result["selected"], 1)
        self.assertEqual(result["measurements"][0]["slow_reads"], ["select_recent"])

    def test_tied_times_favor_fewer_added_indexes(self):
        result = self.evaluate([[(10, 5)], [(1, 14)]])
        self.assertEqual(result["selected"], 0)

    def test_benchmark_rotates_configurations_and_labels_warmups(self):
        self.assertEqual(
            list(benchmark_rounds(2, 2)),
            [(-2, [0, 1]), (-1, [1, 0]), (0, [0, 1]), (1, [1, 0]), (2, [0, 1])],
        )


if __name__ == "__main__":
    unittest.main()
