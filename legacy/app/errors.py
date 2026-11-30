import logging
from http import HTTPStatus

from flask import Flask, jsonify
from werkzeug.exceptions import HTTPException

logger = logging.getLogger(__name__)

_CODE_BY_STATUS = {
    HTTPStatus.BAD_REQUEST: "bad_request",
    HTTPStatus.NOT_FOUND: "not_found",
    HTTPStatus.METHOD_NOT_ALLOWED: "method_not_allowed",
    HTTPStatus.UNSUPPORTED_MEDIA_TYPE: "unsupported_media_type",
    HTTPStatus.UNPROCESSABLE_ENTITY: "validation_error",
    HTTPStatus.INTERNAL_SERVER_ERROR: "internal_error",
    HTTPStatus.SERVICE_UNAVAILABLE: "service_unavailable",
}


def error_code_for(status: int, code: str | None = None) -> str:
    if code:
        return code
    try:
        return _CODE_BY_STATUS[HTTPStatus(status)]
    except ValueError:
        return "error"


def json_error(message: str, status: int, *, code: str | None = None):
    payload = {
        "error": message,
        "code": error_code_for(status, code),
        "status": int(status),
    }
    response = jsonify(payload)
    response.status_code = int(status)
    return response


def register_error_handlers(app: Flask) -> None:
    @app.errorhandler(HTTPException)
    def handle_http_exception(exc: HTTPException):
        status = int(exc.code or HTTPStatus.INTERNAL_SERVER_ERROR)
        message = exc.description or exc.name
        return json_error(message, status)

    @app.errorhandler(Exception)
    def handle_unexpected(exc: Exception):
        if isinstance(exc, HTTPException):
            return handle_http_exception(exc)
        logger.exception("unhandled error")
        return json_error("internal server error", HTTPStatus.INTERNAL_SERVER_ERROR)
