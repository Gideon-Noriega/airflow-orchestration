"""Custom hook for authenticated REST API interactions with retry logic."""
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow.hooks.base import BaseHook


class CustomApiHook(BaseHook):
    conn_name_attr = "api_conn_id"
    default_conn_name = "custom_api_default"
    conn_type = "http"
    hook_name = "Custom API"

    def __init__(self, api_conn_id: str = default_conn_name, **kwargs):
        super().__init__()
        self.api_conn_id = api_conn_id
        self._session: requests.Session | None = None

    def get_conn(self) -> requests.Session:
        if self._session is None:
            self._session = self._create_session()
        return self._session

    def _create_session(self) -> requests.Session:
        conn = self.get_connection(self.api_conn_id)
        session = requests.Session()

        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "POST", "PUT"],
        )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)

        if conn.login and conn.password:
            session.auth = (conn.login, conn.password)
        elif conn.extra_dejson.get("token"):
            session.headers["Authorization"] = f"Bearer {conn.extra_dejson['token']}"

        session.headers.update({
            "Content-Type": "application/json",
            "Accept": "application/json",
        })

        self._base_url = f"{conn.schema or 'https'}://{conn.host}"
        if conn.port:
            self._base_url += f":{conn.port}"

        return session

    def run(
        self,
        endpoint: str,
        method: str = "GET",
        data: dict | None = None,
        params: dict | None = None,
        timeout: int = 30,
    ) -> dict[str, Any]:
        session = self.get_conn()
        url = f"{self._base_url}/{endpoint.lstrip('/')}".rstrip("/")

        self.log.info("%s %s", method, url)

        response = session.request(
            method=method,
            url=url,
            json=data,
            params=params,
            timeout=timeout,
        )
        response.raise_for_status()

        return {
            "status_code": response.status_code,
            "data": response.json() if response.content else None,
            "headers": dict(response.headers),
        }

    def health_check(self) -> bool:
        try:
            result = self.run("/health", timeout=5)
            return result["status_code"] == 200
        except Exception as e:
            self.log.warning("Health check failed: %s", e)
            return False
