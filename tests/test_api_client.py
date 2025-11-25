"""
Unit tests for API Client
"""

import pytest
from unittest.mock import Mock, patch, MagicMock
import requests
from api_ingestion.api_client import APIClient


class TestAPIClient:
    """Test cases for APIClient class"""

    def test_init(self):
        """Test APIClient initialization"""
        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        assert client.base_url == "https://api.example.com"
        assert client.bearer_token == "test_token"
        assert "Authorization" in client.default_headers
        assert client.default_headers["Authorization"] == "Bearer test_token"

    def test_init_strips_trailing_slash(self):
        """Test that base_url trailing slash is removed"""
        client = APIClient(
            base_url="https://api.example.com/",
            bearer_token="test_token"
        )

        assert client.base_url == "https://api.example.com"

    @patch('api_ingestion.api_client.requests.request')
    def test_get_success(self, mock_request):
        """Test successful GET request"""
        mock_response = Mock()
        mock_response.json.return_value = {"data": [1, 2, 3]}
        mock_response.raise_for_status = Mock()
        mock_request.return_value = mock_response

        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        result = client.get("/endpoint")

        assert result == {"data": [1, 2, 3]}
        mock_request.assert_called_once()

    @patch('api_ingestion.api_client.requests.request')
    def test_get_with_params(self, mock_request):
        """Test GET request with query parameters"""
        mock_response = Mock()
        mock_response.json.return_value = {"data": []}
        mock_response.raise_for_status = Mock()
        mock_request.return_value = mock_response

        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        params = {"page": 1, "limit": 10}
        client.get("/endpoint", params=params)

        call_args = mock_request.call_args
        assert call_args[1]["params"] == params

    @patch('api_ingestion.api_client.requests.request')
    def test_fetch_paginated_page_number(self, mock_request):
        """Test paginated fetch with page number strategy"""
        # Mock multiple pages
        responses = [
            Mock(json=lambda: {"data": [1, 2], "has_more": True}),
            Mock(json=lambda: {"data": [3, 4], "has_more": True}),
            Mock(json=lambda: {"data": [5], "has_more": False})
        ]

        for resp in responses:
            resp.raise_for_status = Mock()

        mock_request.side_effect = responses

        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        result = client.fetch_paginated(
            endpoint="/data",
            pagination_strategy="page_number",
            data_key="data",
            next_page_key="has_more",
            page_size=2
        )

        assert len(result) == 5
        assert result == [1, 2, 3, 4, 5]
        assert mock_request.call_count == 3

    @patch('api_ingestion.api_client.requests.request')
    def test_fetch_paginated_max_pages(self, mock_request):
        """Test paginated fetch with max_pages limit"""
        mock_response = Mock()
        mock_response.json.return_value = {"data": [1, 2, 3]}
        mock_response.raise_for_status = Mock()
        mock_request.return_value = mock_response

        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        result = client.fetch_paginated(
            endpoint="/data",
            pagination_strategy="page_number",
            data_key="data",
            page_size=3,
            max_pages=2
        )

        # Should fetch exactly 2 pages
        assert mock_request.call_count == 2
        assert len(result) == 6

    @patch('api_ingestion.api_client.requests.request')
    def test_fetch_paginated_cursor(self, mock_request):
        """Test paginated fetch with cursor strategy"""
        responses = [
            Mock(json=lambda: {"results": [1, 2], "next_cursor": "abc"}),
            Mock(json=lambda: {"results": [3, 4], "next_cursor": None})
        ]

        for resp in responses:
            resp.raise_for_status = Mock()

        mock_request.side_effect = responses

        client = APIClient(
            base_url="https://api.example.com",
            bearer_token="test_token"
        )

        result = client.fetch_paginated(
            endpoint="/data",
            pagination_strategy="cursor",
            data_key="results",
            page_param="cursor",
            next_token_key="next_cursor",
            page_size=2
        )

        assert len(result) == 4
        assert result == [1, 2, 3, 4]
        assert mock_request.call_count == 2


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
