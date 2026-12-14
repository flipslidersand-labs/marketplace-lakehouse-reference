"""Load-failure handling for the dashboard (no Streamlit dependency)."""

import logging

LOAD_ERROR_MESSAGE = "Failed to load data. Please try again later or contact the administrator."

logger = logging.getLogger(__name__)


def report_load_failure(exc: BaseException) -> str:
    """Log the exception details server-side and return the fixed message to show on screen."""
    logger.error("Failed to load dashboard data", exc_info=exc)
    return LOAD_ERROR_MESSAGE
