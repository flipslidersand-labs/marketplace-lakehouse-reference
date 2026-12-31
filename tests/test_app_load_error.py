import logging

from app.load_error import LOAD_ERROR_MESSAGE, report_load_failure


def test_screen_message_is_fixed_and_hides_exception_detail(caplog):
    secret = "host=secret.example.invalid http_path=/sql/1.0/warehouses/abc123"
    with caplog.at_level(logging.ERROR, logger="app.load_error"):
        message = report_load_failure(RuntimeError(secret))

    assert message == LOAD_ERROR_MESSAGE
    assert "secret.example.invalid" not in message
    assert "abc123" not in message


def test_exception_detail_goes_to_server_log(caplog):
    with caplog.at_level(logging.ERROR, logger="app.load_error"):
        try:
            raise RuntimeError("boom-detail")
        except RuntimeError as e:
            report_load_failure(e)

    assert caplog.records
    assert caplog.records[0].exc_info[1].args == ("boom-detail",)
