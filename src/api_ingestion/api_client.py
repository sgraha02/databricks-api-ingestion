"""
API Client with Bearer Token authentication and pagination support
"""

import requests
import time
from typing import Dict, List, Optional, Any, Callable
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class APIClient:
    """
    HTTP API client with Bearer Token auth, pagination, and retry logic
    """

    def __init__(
        self,
        base_url: str,
        bearer_token: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: int = 30,
        max_retries: int = 3
    ):
        """
        Initialize API client

        Args:
            base_url: Base URL for the API
            bearer_token: Bearer token for authentication (optional)
            headers: Additional headers to include in requests
            timeout: Request timeout in seconds
            max_retries: Maximum number of retry attempts
        """
        self.base_url = base_url.rstrip('/')
        self.bearer_token = bearer_token
        self.timeout = timeout
        self.max_retries = max_retries

        self.default_headers = {
            "Content-Type": "application/json",
            "Accept": "application/json"
        }

        # Only add Authorization header if bearer token is provided
        if bearer_token:
            self.default_headers["Authorization"] = f"Bearer {bearer_token}"

        if headers:
            self.default_headers.update(headers)

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((requests.exceptions.RequestException, requests.exceptions.Timeout))
    )
    def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None
    ) -> requests.Response:
        """
        Make HTTP request with retry logic

        Args:
            method: HTTP method (GET, POST, etc.)
            endpoint: API endpoint path
            params: Query parameters
            data: Request body data
            headers: Additional headers

        Returns:
            Response object
        """
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        request_headers = self.default_headers.copy()

        if headers:
            request_headers.update(headers)

        logger.info(f"Making {method} request to {url}")

        response = requests.request(
            method=method,
            url=url,
            params=params,
            json=data,
            headers=request_headers,
            timeout=self.timeout
        )

        response.raise_for_status()
        return response

    def get(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None
    ) -> Dict[str, Any]:
        """
        Make GET request

        Args:
            endpoint: API endpoint path
            params: Query parameters
            headers: Additional headers

        Returns:
            JSON response as dictionary
        """
        response = self._make_request("GET", endpoint, params=params, headers=headers)
        return response.json()

    def fetch_paginated(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        pagination_strategy: str = "page_number",
        data_key: str = "data",
        next_page_key: Optional[str] = None,
        page_param: str = "page",
        page_size_param: str = "page_size",
        page_size: int = 100,
        max_pages: Optional[int] = None,
        next_token_key: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Fetch all pages from a paginated API endpoint

        Args:
            endpoint: API endpoint path
            params: Base query parameters
            pagination_strategy: Type of pagination - 'page_number', 'cursor', or 'offset'
            data_key: Key in response containing the data array
            next_page_key: Key in response indicating if there's a next page
            page_param: Parameter name for page number/cursor
            page_size_param: Parameter name for page size
            page_size: Number of records per page
            max_pages: Maximum number of pages to fetch (None for all)
            next_token_key: Key for next page token/cursor in response

        Returns:
            List of all records across pages
        """
        all_data = []
        current_page = 1
        next_token = None
        offset = 0

        request_params = params.copy() if params else {}

        while True:
            if pagination_strategy == "page_number":
                request_params[page_param] = current_page
                request_params[page_size_param] = page_size
            elif pagination_strategy == "cursor":
                if next_token:
                    request_params[page_param] = next_token
                request_params[page_size_param] = page_size
            elif pagination_strategy == "offset":
                request_params["offset"] = offset
                request_params["limit"] = page_size

            logger.info(f"Fetching page {current_page} from {endpoint}")
            response = self.get(endpoint, params=request_params)

            # Extract data from response
            # Handle case where response is directly an array (data_key = ".")
            if data_key == ".":
                if isinstance(response, list):
                    page_data = response
                else:
                    logger.warning(f"Expected list response but got {type(response)}")
                    page_data = []
            else:
                # Response is a dict with nested data
                if isinstance(response, dict):
                    page_data = response.get(data_key, [])
                else:
                    logger.warning(f"Expected dict response but got {type(response)}")
                    page_data = []

            if not page_data:
                logger.info("No more data to fetch")
                break

            all_data.extend(page_data)
            logger.info(f"Fetched {len(page_data)} records (total: {len(all_data)})")

            # Check if there's a next page
            if next_page_key and not response.get(next_page_key):
                logger.info("No next page indicator found")
                break

            # Handle cursor-based pagination
            if pagination_strategy == "cursor" and next_token_key:
                next_token = response.get(next_token_key)
                if not next_token:
                    logger.info("No next token found")
                    break

            # Check if we've hit the max pages limit
            if max_pages and current_page >= max_pages:
                logger.info(f"Reached max pages limit: {max_pages}")
                break

            # Check if we received fewer records than page_size (likely last page)
            if len(page_data) < page_size:
                logger.info("Received partial page, likely last page")
                break

            current_page += 1
            offset += page_size

            # Small delay to respect rate limits
            time.sleep(0.1)

        logger.info(f"Total records fetched: {len(all_data)}")
        return all_data
