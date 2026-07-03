"""
Testes unitários — Lichess Extractor
Valida o token mock, normalização e DataFrame de saída.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from extractors.lichess_extractor import (
    LichessExtractor,
    _normalize_game,
    _resolve_lichess_token,
)


# ─── Testes do Token Resolver ─────────────────────────────────────────────────

class TestTokenResolver:
    def test_raises_value_error_when_no_token(self):
        with patch.dict("os.environ", {"LICHESS_API_TOKEN": ""}, clear=False):
            with patch("extractors.lichess_extractor.Variable", side_effect=ImportError):
                with pytest.raises(ValueError, match="Token Lichess não configurado"):
                    _resolve_lichess_token()

    def test_returns_env_token_when_set(self):
        with patch.dict("os.environ", {"LICHESS_API_TOKEN": "real_token_123"}, clear=False):
            with patch("extractors.lichess_extractor.Variable", side_effect=ImportError):
                token = _resolve_lichess_token()
        assert token == "real_token_123"

    def test_airflow_variable_takes_priority(self):
        mock_variable = MagicMock()
        mock_variable.get.return_value = "airflow_token_abc"
        with patch("extractors.lichess_extractor.Variable", mock_variable):
            with patch.dict("os.environ", {"LICHESS_API_TOKEN": "env_token"}, clear=False):
                token = _resolve_lichess_token()
        assert token == "airflow_token_abc"


# ─── Testes do Normalizador ───────────────────────────────────────────────────

class TestNormalizeLichessGame:
    SAMPLE_RAW = {
        "id": "abcd1234",
        "rated": True,
        "variant": "standard",
        "speed": "blitz",
        "perf": "blitz",
        "createdAt": 1710000000000,
        "lastMoveAt": 1710003600000,
        "status": "mate",
        "winner": "white",
        "players": {
            "white": {"user": {"id": "demetrius01", "name": "Demetrius01"}, "rating": 1500},
            "black": {"user": {"id": "opponent", "name": "Opponent"}, "rating": 1480},
        },
        "moves": "e4 e5 Nf3",
        "clock": {"initial": 180, "increment": 2},
    }

    def test_normalize_basic(self):
        result = _normalize_game(self.SAMPLE_RAW)
        assert result["game_id"] == "abcd1234"
        assert result["variant"] == "standard"
        assert result["speed"] == "blitz"
        assert result["status"] == "mate"
        assert result["white_id"] == "demetrius01"
        assert result["white_rating"] == 1500
        assert result["white_result"] == "win"
        assert result["black_id"] == "opponent"
        assert result["black_result"] == "loss"
        assert result["clock_initial"] == 180
        assert result["clock_increment"] == 2
        assert result["moves"] == "e4 e5 Nf3"

    def test_draw_result(self):
        raw = {**self.SAMPLE_RAW, "winner": None, "status": "draw"}
        result = _normalize_game(raw)
        assert result["white_result"] == "draw"
        assert result["black_result"] == "draw"

    def test_timestamps_converted(self):
        result = _normalize_game(self.SAMPLE_RAW)
        assert isinstance(result["created_at"], datetime)
        assert result["created_at"].tzinfo is not None


# ─── Testes do Extractor (modo mock) ─────────────────────────────────────────

class TestLichessExtractor:
    @patch("extractors.lichess_extractor._resolve_lichess_token", return_value="fake_token_123")
    def test_initialization(self, mock_resolve_token):
        extractor = LichessExtractor(username="Demetrius01")
        assert extractor.username == "Demetrius01"
        assert extractor._token == "fake_token_123"
        assert extractor._client.extra_headers.get("Authorization") == "Bearer fake_token_123"

    @patch("extractors.lichess_extractor._resolve_lichess_token", return_value="fake_token_123")
    def test_extract_games_success(self, mock_resolve_token):
        extractor = LichessExtractor(username="Demetrius01")
        
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.iter_lines.return_value = [
            b'{"id":"game_1","rated":true,"variant":"standard","speed":"blitz","perf":"blitz","createdAt":1710000000000,"lastMoveAt":1710003600000,"status":"mate","winner":"white","players":{"white":{"user":{"id":"demetrius01"},"rating":1500},"black":{"user":{"id":"opponent"},"rating":1480}},"moves":"e4 e5 Nf3","clock":{"initial":180,"increment":2}}',
            b'{"id":"game_2","rated":false,"variant":"standard","speed":"bullet","perf":"bullet","createdAt":1710010000000,"lastMoveAt":1710011000000,"status":"resign","winner":"black","players":{"white":{"user":{"id":"opponent2"},"rating":1600},"black":{"user":{"id":"demetrius01"},"rating":1505}},"moves":"d4 d5 c4 e6","clock":{"initial":60,"increment":0}}'
        ]
        
        with patch.object(extractor._client, "stream_get") as mock_stream_get:
            mock_stream_get.return_value.__enter__.return_value = mock_response
            
            df = extractor.extract_games(max_games=2)
            
            assert not df.empty
            assert len(df) == 2
            assert df["game_id"].iloc[0] == "game_1"
            assert df["game_id"].iloc[1] == "game_2"
            assert df["white_rating"].iloc[0] == 1500
            assert df["black_rating"].iloc[1] == 1505
            assert df["white_result"].iloc[0] == "win"
            assert df["black_result"].iloc[1] == "win"
            assert df["rated"].iloc[0] is True
            assert df["rated"].iloc[1] is False
