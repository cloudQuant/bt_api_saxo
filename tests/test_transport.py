from bt_api_saxo.transport import SaxoTransportConfig, build_request_context


def test_transport_config_uses_timeout_and_base_url() -> None:
    config = SaxoTransportConfig(base_url="https://gateway.saxobank.com/sim/openapi", timeout_sec=12.5)

    assert config.base_url == "https://gateway.saxobank.com/sim/openapi"
    assert config.timeout_sec == 12.5


def test_build_request_context_combines_method_path_headers_and_timeout() -> None:
    context = build_request_context(
        method="GET",
        path="/port/v1/balances/me",
        headers={"Authorization": "Bearer demo"},
        timeout_sec=8.0,
    )

    assert context["method"] == "GET"
    assert context["path"] == "/port/v1/balances/me"
    assert context["headers"]["Authorization"] == "Bearer demo"
    assert context["timeout_sec"] == 8.0
