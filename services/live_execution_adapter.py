"""Execution adapter boundary. Live routing intentionally remains unavailable.

All adapters must consume the shared execution policy. A live adapter cannot be
enabled until broker order permissions, durable order IDs, fill streaming,
cancellation, stop protection and reconciliation are independently verified.
"""
from services.execution_policy import evaluate_entry_policy


class LiveExecutionDisabled(RuntimeError):
    pass


class LiveExecutionAdapter:
    """Fail-closed placeholder; does not instantiate FYERS order APIs."""

    mode = "LIVE"
    enabled = False

    def status(self):
        return {
            "mode": self.mode, "enabled": False,
            "broker_order_access": "NOT_CONFIGURED",
            "reason": "LIVE_EXECUTION_DISABLED_UNTIL_BROKER_FILL_AND_RECONCILIATION_VALIDATION",
        }

    def prepare_entry(self, **policy_inputs):
        """Run shared pre-trade policy against broker-sourced account state only."""
        daily = policy_inputs.get("daily_stats")
        if not isinstance(daily, dict) or daily.get("source") != "BROKER_ACCOUNT":
            raise LiveExecutionDisabled("LIVE_BROKER_DAILY_RISK_SNAPSHOT_REQUIRED")
        if daily.get("journal_available") is not True:
            raise LiveExecutionDisabled("LIVE_BROKER_DAILY_RISK_SNAPSHOT_INVALID")
        if "equity" not in policy_inputs or "positions" not in policy_inputs:
            raise LiveExecutionDisabled("LIVE_BROKER_EQUITY_AND_POSITION_SNAPSHOT_REQUIRED")
        return evaluate_entry_policy(**policy_inputs)

    def submit_entry(self, *args, **kwargs):
        raise LiveExecutionDisabled("LIVE_ORDER_PLACEMENT_DISABLED")

    def modify_protective_stop(self, *args, **kwargs):
        raise LiveExecutionDisabled("LIVE_ORDER_PLACEMENT_DISABLED")

    def close_position(self, *args, **kwargs):
        raise LiveExecutionDisabled("LIVE_ORDER_PLACEMENT_DISABLED")


def execution_parity_contract():
    """Machine-readable declaration of the shared policy boundary."""
    return {
        "strategy_engine": "services.strategy_engine.evaluate_setup",
        "entry_policy": "services.execution_policy.evaluate_entry_policy",
        "risk_checks": "services.risk.assess_new_entry (account daily PnL supplied by adapter)",
        "order_terms": "services.execution_contract.build_executable_order_terms",
        "position_reconciliation": "services.position_reconciliation.reconcile_position_books",
        "paper_adapter": "services.paper_broker",
        "live_adapter": "DISABLED_FAIL_CLOSED",
        "shared_rules": [
            "signal_generation", "entry_price_side", "initial_stop", "target_r",
            "position_sizing", "participation_cap", "net_reward_risk",
            "portfolio_risk", "protective_stop_policy",
        ],
        "execution_differences": [
            "paper_simulated_fills_vs_broker_fills",
            "partial_fills_and_rejections",
            "broker_order_ids_and_cancellation",
            "exchange_protective_order_acknowledgement",
            "broker_position_reconciliation",
        ],
        "live_orders_enabled": False,
    }
