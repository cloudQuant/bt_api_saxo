"""L0 `BaseVenueContractSuite` & pure L1 boundary tests for `bt_api_saxo`."""

from __future__ import annotations

import ast
import importlib
import tomllib
from decimal import Decimal
from pathlib import Path
from typing import Any

from bt_api_base.contracts.models import OrderRequest, OrderSide, OrderType
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)
from bt_api_base.testing import BaseVenueContractSuite

from bt_api_saxo.errors import SaxoErrorTranslator
from bt_api_saxo.manifest import build_manifest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src" / "bt_api_saxo"


def _load_ref(ref: str) -> Any:
    mod_name, attr_name = ref.split(":", 1)
    mod = importlib.import_module(mod_name)
    return getattr(mod, attr_name)


class TestSaxoVenueContractSuite(BaseVenueContractSuite):
    """Run the full shared L0 `BaseVenueContractSuite` across `SAXO___STK` & `SAXO___FX`."""

    def build_manifest(self) -> VenuePluginManifest:
        return build_manifest()

    def sample_symbols(self, route_key: str) -> tuple[str, ...]:
        if route_key == "SAXO___FX":
            return ("FxSpot:21", "FxSpot:22", "FxForwards:21")
        return ("Stock:211", "Stock:1650", "CfdOnStock:211")

    def sample_raw_error(self) -> dict[str, object]:
        return {
            "ErrorInfo": {
                "ErrorCode": "WouldExceedMargin",
                "Message": "Order would exceed available margin",
            }
        }

    def sample_valid_order_request(
        self,
        route_key: str,
        descriptor: RouteDescriptor,
    ) -> OrderRequest:
        del descriptor
        if route_key == "SAXO___FX":
            return OrderRequest(
                symbol="FxSpot:21",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10000"),
                quantity_unit="base",
                price=Decimal("1.0500"),
            )
        return OrderRequest(
            symbol="Stock:211",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            quantity_unit="shares",
            price=Decimal("240.00"),
        )


def test_pyproject_single_entry_point_and_python_311() -> None:
    """Verify `pyproject.toml` declares `bt_api_base` 1.x, `>=3.11`, and `bt_api.providers`."""
    data = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    project = data["project"]
    assert project["requires-python"] == ">=3.11"
    assert project["dependencies"] == ["bt_api_base>=1.0.0,<2.0.0"]
    entry_points = project["entry-points"]
    assert list(entry_points.keys()) == ["bt_api.providers"]
    assert entry_points["bt_api.providers"] == {"saxo": "bt_api_saxo.manifest:build_manifest"}
    loaded = _load_ref(entry_points["bt_api.providers"]["saxo"])
    manifest = loaded()
    assert isinstance(manifest, VenuePluginManifest)
    assert manifest.venue == "SAXO"


def test_zero_reverse_imports_of_bt_api_py_in_src() -> None:
    """Guarantee strict L1 isolation: zero `bt_api_py` imports anywhere under `src/bt_api_saxo`."""
    py_files = sorted(SRC_DIR.rglob("*.py"))
    assert len(py_files) >= 22
    for py_path in py_files:
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("bt_api_py"), f"Forbidden import in {py_path}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("bt_api_py"), f"Forbidden import in {py_path}"


def test_manifest_honesty_excludes_cancel_all_and_declares_six_typed_ports() -> None:
    """Verify no fake capabilities (`cancel_all` excluded) and all 6 L0 typed ports are wired."""
    manifest = build_manifest()
    assert set(manifest.routes) == {"SAXO___STK", "SAXO___FX"}
    translator_cls = _load_ref(manifest.error_translator_ref or "")
    assert translator_cls is SaxoErrorTranslator

    expected_ports = {
        SymbolCodecPort,
        MarketStreamPort,
        AccountSessionPort,
        MarketSessionProviderPort,
        ExecutionIdentityAssurancePort,
        OrderPositionEvidencePort,
    }
    for route_key, desc in manifest.routes.items():
        assert "cancel_all" not in desc.capabilities, f"{route_key} must not claim cancel_all"
        assert desc.amend_semantics == "amend_atomic"
        assert desc.execution_ids_trading_day_scoped is False
        assert set(desc.typed_ports.keys()) == expected_ports
        for port_type, factory_ref in desc.typed_ports.items():
            assert callable(_load_ref(factory_ref)), f"Unresolvable {port_type} on {route_key}"
