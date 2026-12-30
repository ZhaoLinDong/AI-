from __future__ import annotations

import json
import typing as t

import httpx
from fastapi import FastAPI
from fastapi_problem.error import Problem, StatusProblem
from fastapi_problem.handler import ExceptionHandler, add_exception_handler, new_exception_handler
from starlette.requests import Request
from starlette.responses import JSONResponse


class InvalidPdfProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:invalid-pdf"
    title = "Invalid PDF File"
    status = 400


class ResourceNotFoundProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:resource-not-found"
    title = "Resource Not Found"
    status = 404


class DuplicateDatasetProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:duplicate-dataset"
    title = "Dataset Already Exists"
    status = 409


class ValidationProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:validation-error"
    title = "Validation Error"
    status = 422


class UpstreamProxyProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:upstream-proxy-error"
    title = "Upstream Proxy Error"
    status = 502


class OpenListGatewayProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:openlist-gateway-error"
    title = "OpenList Gateway Error"
    status = 502


class StagingNotEmptyProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:staging-not-empty"
    title = "Staging Directory Not Empty"
    status = 503


class UpstreamTimeoutProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:upstream-timeout"
    title = "Upstream Service Timeout"
    status = 504
    headers_ = {"Retry-After": "5"}


class InternalServerProblem(StatusProblem):
    type_ = "urn:ts-mirror:problem:internal-error"
    title = "Internal Server Error"
    status = 500

    def __init__(self, _raw_detail: str | None = None, **kwargs: t.Any) -> None:
        super().__init__(detail="服务内部处理异常，请查看本地运行日志。", **kwargs)


def _handle_timeout(_eh: ExceptionHandler, _request: Request, _exc: Exception) -> Problem:
    return UpstreamTimeoutProblem(
        detail="上游服务或代理请求超时，请稍后重试。",
        retryable=True,
    )


def _attach_instance_post_hook(
    content: dict[str, t.Any],
    request: Request,
    response: JSONResponse,
) -> tuple[dict[str, t.Any], JSONResponse]:
    content.setdefault("instance", request.url.path)
    response.body = json.dumps(content, ensure_ascii=False).encode("utf-8")
    return content, response


def register_problem_handlers(app: FastAPI) -> ExceptionHandler:
    eh = new_exception_handler(
        unhandled_wrappers={"default": InternalServerProblem, "422": ValidationProblem},
        handlers={
            TimeoutError: _handle_timeout,
            httpx.TimeoutException: _handle_timeout,
        },
        post_hooks=[_attach_instance_post_hook],
    )
    return add_exception_handler(app, eh)
