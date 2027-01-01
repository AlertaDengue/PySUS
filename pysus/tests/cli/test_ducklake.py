"""Tests for pysus.cli.ducklake CLI commands (Phase 2.3)."""

from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, create_autospec, patch

import httpx
import pytest
from pysus.api.ducklake.client import DuckLake
from pysus.api.ducklake.functional import download_http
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


async def _write_path(file, output):
    """Stand in for a download: the content is the remote path."""
    output.write_text(file.path.as_posix())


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
        client.download.side_effect = _write_path
        mock_client.return_value = client

        result = runner.invoke(
            app,
            ["ducklake", "download", slug, *options, "-o", str(tmp_path)],
        )

        assert result.exit_code == 0, result.output
        assert sorted(f.name for f in tmp_path.iterdir()) == [
            f"{name}.parquet" for name in expected
        ]

    @patch("pysus.cli.ducklake._get_ducklake")
    def test_download_keeps_files_that_share_a_name(
        self, mock_client, tmp_path
    ):
        # As in the catalog: two sources publish a ZIKABR25.parquet.
        folder = "public/data/{}/sinan/ZIKA/{}/_/BR"
        ftp = f"{folder.format('ftp', 2025)}/ZIKABR25.parquet"
        dadosgov = f"{folder.format('dadosgov', 2025)}/zikabr25.parquet"
        single = f"{folder.format('ftp', 2024)}/ZIKABR24.parquet"

        async def query(**kwargs):
            return [
                SimpleNamespace(
                    path=Path(path),
                    record=SimpleNamespace(state=None, year=2025),
                )
                for path in (ftp, dadosgov, single)
            ]

        ds = MagicMock(spec=["name", "query"])
        ds.name = "sinan"
        ds.query = query
        client = create_autospec(DuckLake, instance=True)
        client.datasets.return_value = [ds]
        client.download.side_effect = _write_path
        mock_client.return_value = client

        result = runner.invoke(
            app, ["ducklake", "download", "sinan", "-o", str(tmp_path)]
        )

        assert result.exit_code == 0, result.output
        saved = {
            f.relative_to(tmp_path).as_posix(): f.read_text()
            for f in tmp_path.rglob("*")
            if f.is_file()
        }
        assert saved == {
            ftp: ftp,
            dadosgov: dadosgov,
            "ZIKABR24.parquet": single,
        }

    @pytest.mark.parametrize(
        ("outcome", "content"),
        [
            ("refused", b"old"),
            ("cut short", b"old"),
            ("timeout", b"old"),
            ("complete", b"new"),
        ],
    )
    @patch("pysus.cli.ducklake._get_ducklake")
    def test_download_replaces_a_file_only_when_complete(
        self, mock_client, tmp_path, outcome, content
    ):
        class CutShort(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"ne"
                if outcome == "timeout":
                    raise httpx.ReadTimeout("no answer")
                raise httpx.ReadError("connection lost")

        def answer(request):
            if request.method == "HEAD" or outcome == "complete":
                return httpx.Response(200, content=b"new")
            if outcome == "refused":
                return httpx.Response(500)
            return httpx.Response(200, stream=CutShort())

        outputs = []

        async def download(file, output):
            outputs.append(output)
            await download_http(file.path, output)

        ds = MagicMock(spec=["name", "query"])
        ds.name = "sim"
        ds.query = AsyncMock(
            return_value=[
                SimpleNamespace(
                    path=Path("public/data/AC22.parquet"),
                    record=SimpleNamespace(state="AC", year=2022),
                )
            ]
        )
        client = create_autospec(DuckLake, instance=True)
        client.datasets.return_value = [ds]
        client.download.side_effect = download
        mock_client.return_value = client

        dest = tmp_path / "AC22.parquet"
        dest.write_bytes(b"old")
        http = partial(httpx.AsyncClient, transport=httpx.MockTransport(answer))
        functional = "pysus.api.ducklake.functional"
        with (
            patch(f"{functional}.httpx.AsyncClient", http),
            patch(f"{functional}.sleep", new_callable=AsyncMock),
        ):
            result = runner.invoke(
                app, ["ducklake", "download", "sim", "-o", str(tmp_path)]
            )

        assert (result.exit_code == 0) == (outcome == "complete")
        assert dest.read_bytes() == content
        # A rename is only safe inside one folder.
        assert [o.parent for o in outputs] == [tmp_path]
        # No temporary file is left behind.
        assert list(tmp_path.iterdir()) == [dest]
