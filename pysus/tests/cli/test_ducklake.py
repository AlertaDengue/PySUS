"""Tests for pysus.cli.ducklake CLI commands (Phase 2.3)."""

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, create_autospec, patch

import pytest
from pysus.api.ducklake.client import DuckLake
from pysus.cli import app
from typer.testing import CliRunner

runner = CliRunner()


def _make_mock_dataset(name="dengue", long_name="Dengue dataset"):
    ds = MagicMock()
    ds.name = name
    ds.long_name = long_name
    ds.description = "Test dataset"
    ds.path = f"/data/{name}/file.parquet"
    return ds


class TestDuckLakeList:
    @patch("pysus.cli.ducklake._list_datasets")
    def test_list_all_datasets(self, mock_list):
        mock_list.return_value = [
            _make_mock_dataset("dengue", "Dengue data"),
            _make_mock_dataset("malaria", "Malaria data"),
        ]
        result = runner.invoke(app, ["ducklake", "list"])
        assert result.exit_code == 0
        assert "dengue" in result.output
        assert "Total:" in result.output


class TestDuckLakeSearch:
    @patch("pysus.cli.ducklake._list_datasets")
    def test_search_match(self, mock_list):
        mock_list.return_value = [
            _make_mock_dataset("dengue", "Dengue data"),
        ]
        result = runner.invoke(app, ["ducklake", "search", "dengue"])
        assert result.exit_code == 0
        assert "dengue" in result.output

    @patch("pysus.cli.ducklake._list_datasets")
    def test_search_no_match(self, mock_list):
        mock_list.return_value = [
            _make_mock_dataset("dengue", "Dengue data"),
        ]
        result = runner.invoke(app, ["ducklake", "search", "xyzzy"])
        assert result.exit_code == 1


class TestDuckLakeShow:
    @patch("pysus.cli.ducklake._list_datasets")
    def test_show_known(self, mock_list):
        mock_list.return_value = [
            _make_mock_dataset("dengue", "Dengue data"),
        ]
        result = runner.invoke(app, ["ducklake", "show", "dengue"])
        assert result.exit_code == 0
        assert "Dataset: dengue" in result.output

    @patch("pysus.cli.ducklake._list_datasets")
    def test_show_unknown(self, mock_list):
        mock_list.return_value = []
        result = runner.invoke(app, ["ducklake", "show", "FAKE"])
        assert result.exit_code == 1
        assert "not found" in result.output


class TestDuckLakeDownload:
    @pytest.mark.parametrize(
        ("slug", "options", "expected"),
        [
            # The state file replaces the national copy (issue #398).
            ("sim", ["--state", "AC", "--year", "2022"], ["AC22"]),
            ("sinasc", ["--state", "ac", "--year", "2022"], ["AC22"]),
            # RJ has no file here, so the national one is still needed.
            ("sim", ["--state", "RJ", "--year", "2022"], ["BR22"]),
            # Without a state filter nothing is dropped.
            ("sim", ["--year", "2022"], ["AC22", "BR22"]),
            # Elsewhere national files are not copies of the state files.
            ("cnes", ["--state", "AC", "--year", "2022"], ["AC22", "BR22"]),
        ],
    )
    @patch("pysus.cli.ducklake._get_ducklake")
    def test_download(self, mock_client, tmp_path, slug, options, expected):
        catalog = [
            SimpleNamespace(
                path=Path(f"public/data/{name}.parquet"),
                record=SimpleNamespace(state=file_state, year=2022),
            )
            for name, file_state in [("AC22", "AC"), ("BR22", None)]
        ]

        async def query(group=None, state=None, year=None):
            return [
                f
                for f in catalog
                if not state or f.record.state in (state.upper(), None)
            ]

        ds = MagicMock(spec=["name", "query"])
        ds.name = slug
        ds.query = query
        # autospec checks the arguments of connect, close and download too.
        client = create_autospec(DuckLake, instance=True)
        client.datasets.return_value = [ds]
        mock_client.return_value = client

        result = runner.invoke(
            app,
            ["ducklake", "download", slug, *options, "-o", str(tmp_path)],
        )

        assert result.exit_code == 0, result.output
        assert [c.args[1] for c in client.download.call_args_list] == [
            tmp_path / f"{name}.parquet" for name in expected
        ]
