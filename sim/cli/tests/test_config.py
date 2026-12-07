from __future__ import annotations

import unittest

from pydantic import ValidationError

from simctl.config import StrategyConfig, get_strategy_dir_name


class StrategyConfigTests(unittest.TestCase):
    def test_rs_default_directory_name(self) -> None:
        strategy = StrategyConfig(name="RS")

        self.assertEqual(
            get_strategy_dir_name(strategy, num_nodes=10, msg_size=100_000),
            "RS-d16-p16-n10-100000",
        )

    def test_rs_custom_forward_multiplier_and_relay_mode(self) -> None:
        strategy = StrategyConfig(
            name="RS",
            data_shards=8,
            parity_shards=8,
            forward_multiplier=2,
            relay_mode="AfterValidation",
        )

        self.assertEqual(
            get_strategy_dir_name(strategy, num_nodes=100, msg_size=262_144),
            "RS-d8-p8-fm2-aftervalidation-n100-262144",
        )

    def test_whole_strategy_and_relay_mode_are_supported(self) -> None:
        strategy = StrategyConfig(name="Whole", relay_mode="AfterValidation")

        self.assertEqual(
            get_strategy_dir_name(strategy, num_nodes=10, msg_size=65_536),
            "Whole-aftervalidation-n10-65536",
        )

    def test_unsupported_strategy_name_is_rejected(self) -> None:
        with self.assertRaises(ValidationError):
            StrategyConfig(name="unsupported")  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
