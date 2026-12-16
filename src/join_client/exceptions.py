"""Errors the client raises."""


class JoinAPIError(Exception):
    """A request failed. The base of the errors below.

    Args:
        message: What went wrong.
        status_code: The HTTP status, for errors from the API.
        response_body: The API's response, for errors from the API.
    """

    def __init__(self, message, status_code=None, response_body=None):
        super().__init__(message)
        self.status_code = status_code
        self.response_body = response_body


class BadRequestError(JoinAPIError):
    """The request is invalid; the message names the field (HTTP 400)."""


class NotFoundError(JoinAPIError):
    """No such run, or no outputs for it yet (HTTP 404)."""


class ServerError(JoinAPIError):
    """The service failed, or a service it depends on did (HTTP 5xx)."""
