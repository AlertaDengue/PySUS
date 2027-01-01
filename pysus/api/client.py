"""Main orchestrator for the PySUS data pipeline.

Manages file downloads, local state tracking, catalog attachment,
Parquet conversion, and query execution across multiple backends.

Supports both asynchronous (``async with PySUS() as c:``) and synchronous
(``with PySUS() as c:``) usage.  When entered synchronously, every async
method automatically runs on a persistent event loop so callers never
need ``async``/``await``.
"""

import asyncio
import enum
import functools
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import anyio
import duckdb
import pandas as pd
from duckdb import func
from pysus import CACHEPATH
from pysus.api.types import Origin
from sqlalchemy import DateTime, Enum, Integer, String, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker
from sqlalchemy.pool import NullPool

from .dadosgov import DadosGovClient
from .ducklake.client import DuckLake
from .ducklake.models import File
from .errors import (
    ConnectionError,
    DownloadError,
    FormatError,
    ValidationError,
    warn,
)
from .extensions import Parquet
from .ftp import FTPClient
from .models import BaseLocalFile, BaseRemoteFile
from .saude import SaudeClient

if TYPE_CHECKING:  # pragma: no cover
    from duckdb import DuckDBPyConnection


# Datasets whose national files (``state`` is NULL in the catalog) repeat the
# records of the per-state files, so returning both counts them twice.
_NATIONAL_COPY_DATASETS = frozenset({"sim", "sinasc"})


def _drop_national_copies(
    dataset: str,
    files: list[File],
    state: str | list[str] | None,
) -> list[File]:
    """Drop national files already covered by the requested states' files.

    Only SIM and SINASC are affected.  A national file is kept when any
    requested state has no file of its own for that year, so it still works
    as a fallback.  It is not filtered by state, so a warning says so.
    """
    if not state or dataset.lower() not in _NATIONAL_COPY_DATASETS:
        return files

    wanted = {s.upper() for s in ([state] if isinstance(state, str) else state)}

    covered: dict[int | None, set[str]] = {}
    for f in files:
        if f.record.state:
            covered.setdefault(f.record.year, set()).add(f.record.state.upper())

    kept = [
        f
        for f in files
        if f.record.state or not wanted <= covered.get(f.record.year, set())
    ]

    gaps: dict[str, set[str]] = {}
    for f in kept:
        if not f.record.state:
            missing = sorted(wanted - covered.get(f.record.year, set()))
            years = gaps.setdefault(", ".join(missing), set())
            years.add(str(f.record.year or "no year"))
    if gaps:
        found = "; ".join(
            f"{states} ({', '.join(sorted(years))})"
            for states, years in gaps.items()
        )
        warn(
            f"{dataset.upper()}: this query found no state file for {found}, "
            "so it includes national files. They have the rows of every "
            "state, and can repeat those of state files or of each other."
        )

    return kept


def _run_sync(coro):  # type: ignore[no-untyped-def]
    """Execute *coro* synchronously.

    Handles the ``nest_asyncio`` requirement for Jupyter environments.
    Used by convenience functions in ``databases.py`` that need to bridge
    async pipelines into a synchronous call.
    """
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop and loop.is_running():
        try:
            import nest_asyncio  # type: ignore[import-untyped]

            nest_asyncio.apply()
        except ImportError:
            msg = (
                "nest_asyncio is required when running inside Jupyter. "
                "Install it with: pip install nest_asyncio"
            )
            raise RuntimeError(msg) from None
        return loop.run_until_complete(coro)

    return asyncio.run(coro)


def _sync_aware(method):
    """Decorator that makes an async method callable in both sync and async
    contexts.

    In **sync mode** (``self._sync is True`` and not already inside
    ``_run_async``), the coroutine is executed immediately via the
    instance's persistent event loop and the value is returned directly.

    In **async mode**, the coroutine is returned for the caller to
    ``await``.  Nested calls from within an already-running ``_run_async``
    also fall through to this path so that ``await`` works normally on
    the event loop.
    """

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):  # type: ignore[no-untyped-def]
        coro = method(self, *args, **kwargs)
        if getattr(self, "_sync", False) and not getattr(
            self,
            "_sync_running",
            False,
        ):
            return self._run_async(coro)
        return coro

    return wrapper


class Base(DeclarativeBase):
    """Base declarative class for SQLAlchemy ORM models."""


class DownloadStatus(enum.Enum):
    """Download status values tracked for each local file."""

    PENDING = "pending"
    DOWNLOADING = "downloading"
    COMPLETED = "completed"
    FAILED = "failed"
    MISSING = "missing"


class LocalFileState(Base):
    """ORM model tracking the state of a downloaded local file."""

    __tablename__ = "local_file_state"
    path: Mapped[str] = mapped_column(String, primary_key=True)
    remote_path: Mapped[str] = mapped_column(String, nullable=False)
    client_name: Mapped[str] = mapped_column(String, nullable=False)

    year: Mapped[int | None] = mapped_column(Integer, nullable=True)
    month: Mapped[int | None] = mapped_column(Integer, nullable=True)
    state: Mapped[str | None] = mapped_column(String, nullable=True)
    group: Mapped[str | None] = mapped_column(String, nullable=True)

    status: Mapped[DownloadStatus] = mapped_column(
        Enum(DownloadStatus),
        default=DownloadStatus.PENDING,
    )
    sha256: Mapped[str | None] = mapped_column(String, nullable=True)
    last_synced: Mapped[datetime] = mapped_column(
        DateTime,
        default=lambda: datetime.now(timezone.utc).replace(tzinfo=None),
    )


class PySUS:
    """Central orchestrator for downloading and querying PySUS datasets."""

    def __init__(self, db_path: Path = CACHEPATH / "config.db"):
        """Initialize the PySUS orchestrator.

        Creates a SQLAlchemy engine backed by DuckDB, initializes the
        schema, and sets up the session factory.

        Parameters
        ----------
        db_path : Path, optional
            Path to the DuckDB database file. Defaults to
            ``CACHEPATH / "config.db"``.
        """

        db_path = Path(db_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)

        self.cachepath = db_path.parent
        self.engine = create_engine(
            f"duckdb:///{db_path.resolve().as_posix()}",
            poolclass=NullPool,
        )
        Base.metadata.create_all(self.engine)
        self.Session = sessionmaker(bind=self.engine)

        self._ducklake: DuckLake | None = None
        self._ftp: FTPClient | None = None
        self._dadosgov: DadosGovClient | None = None
        self._saude: SaudeClient | None = None

        self._sync = False
        self._sync_running = False
        self._loop: asyncio.AbstractEventLoop | None = None

    def _run_async(self, coro):  # type: ignore[no-untyped-def]
        """Execute *coro* synchronously using the persistent event loop.

        If no persistent loop exists yet, creates one.  Handles the
        ``nest_asyncio`` requirement for Jupyter environments.
        """
        if self._sync_running:
            return (
                self._loop.run_until_complete(coro)
                if self._loop
                else asyncio.run(coro)
            )

        self._sync_running = True
        try:
            if self._loop is not None and not self._loop.is_closed():
                return self._loop.run_until_complete(coro)

            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None

            if running and running.is_running():
                try:
                    import nest_asyncio  # type: ignore[import-untyped]

                    nest_asyncio.apply()
                except ImportError:
                    msg = (
                        "nest_asyncio is required when running inside Jupyter. "
                        "Install it with: pip install nest_asyncio"
                    )
                    raise RuntimeError(msg) from None
                return running.run_until_complete(coro)

            return asyncio.run(coro)
        finally:
            self._sync_running = False

    def __enter__(self) -> "PySUS":
        """Enter synchronous context.

        Creates a persistent event loop and initialises the async clients
        on it so that subsequent sync method calls reuse the same loop.
        """
        self._sync = True
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running and running.is_running():
            try:
                import nest_asyncio  # type: ignore[import-untyped]

                nest_asyncio.apply()
            except ImportError:
                msg = (
                    "nest_asyncio is required when running inside Jupyter. "
                    "Install it with: pip install nest_asyncio"
                )
                raise RuntimeError(msg) from None
            self._loop = running
        else:
            self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self._loop)
            self._loop.run_until_complete(self.__aenter__())
        return self

    def __exit__(  # type: ignore[no-untyped-def]
        self,
        exc_type,
        exc_val,
        exc_tb,
    ) -> None:
        """Exit synchronous context, closing the persistent event loop."""
        if self._loop is not None and not self._loop.is_closed():
            if not self._loop.is_running():
                self._loop.run_until_complete(
                    self.__aexit__(exc_type, exc_val, exc_tb),
                )
                self._loop.close()
        self._sync = False
        self._loop = None

    async def __aenter__(self):
        self._ducklake = DuckLake()
        await self._ducklake.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Clean up all client connections and dispose of the engine."""

        if self._ducklake:
            await self._ducklake.close()
        if self._ftp:
            await self._ftp.close()
        if self._dadosgov:
            await self._dadosgov.close()
        if self._saude:
            await self._saude.close()
        self.engine.dispose()

    @_sync_aware
    async def get_ducklake(
        self,
        callback: Callable[[int, int], None] | None = None,
    ) -> DuckLake:
        """Return the DuckLake client, initializing it lazily if needed."""
        if self._ducklake is None:
            self._ducklake = DuckLake()
            await self._ducklake.connect(callback=callback)
        return self._ducklake

    @_sync_aware
    async def get_dadosgov(self, access_token: str | None) -> DadosGovClient:
        """Return the DadosGov client, connecting lazily if needed."""

        if self._dadosgov is None:
            self._dadosgov = DadosGovClient()
            await self._dadosgov.connect(token=access_token)
        return self._dadosgov

    @_sync_aware
    async def get_ftp(self) -> FTPClient:
        """Return the FTP client, connecting lazily if needed."""

        if self._ftp is None:
            self._ftp = FTPClient()
            await self._ftp.connect()
        return self._ftp

    @_sync_aware
    async def get_saude(self) -> SaudeClient:
        """Return the Saude (dadosabertos.saude.gov.br) client.

        No authentication is required; the client is lazily created.
        """

        if self._saude is None:
            self._saude = SaudeClient()
        return self._saude

    @_sync_aware
    async def get_local_file(
        self,
        file: BaseRemoteFile,
    ) -> BaseLocalFile | None:
        """Look up a previously downloaded file by its remote path."""

        from pysus.api.extensions import ExtensionFactory

        client_name = file.client.name.lower()
        remote_path = file.path

        with self.Session() as session:
            records = (
                session.query(LocalFileState)
                .filter_by(
                    remote_path=str(remote_path),
                    client_name=str(client_name),
                    status=DownloadStatus.COMPLETED,
                )
                .all()
            )

            if not records:
                return None

            parquet_version = next(
                (r for r in records if str(r.path).endswith(".parquet")), None
            )
            record = parquet_version or records[0]

            return await ExtensionFactory.instantiate(str(record.path))

    def _get_dest_path(self, file: BaseRemoteFile) -> Path:
        """Build the local filesystem path for a given remote file."""

        client_name = file.client.name.lower()
        dataset_name = file.dataset.name.lower()

        group_name = ""
        if hasattr(file, "group") and file.group:
            group_name = getattr(file.group, "name", "")

        base_dir = self.cachepath / "downloads" / client_name / dataset_name

        if group_name:
            return base_dir / group_name / file.basename

        return base_dir / file.basename

    @_sync_aware
    async def _update_state(
        self,
        local_path: Path,
        remote_path: str,
        client_name: str,
        status: DownloadStatus,
        year: int | None = None,
        month: int | None = None,
        state: str | None = None,
        group: str | None = None,
    ):
        """Create or update the LocalFileState record for a file."""

        with self.Session() as session:
            record = (
                session.query(LocalFileState)
                .filter_by(
                    path=str(local_path),
                )
                .first()
            )
            if not record:
                record = LocalFileState(
                    path=str(local_path),
                    remote_path=str(remote_path),
                    client_name=client_name,
                    year=year,
                    month=month,
                    state=state,
                    group=group,
                )
                session.add(record)
            else:
                # download() creates the record as DOWNLOADING with no
                # metadata and then completes it with the year, month,
                # state and group parsed from the remote file. Without
                # this the second call only moved `status`, so the
                # metadata columns stayed NULL for every file ever
                # downloaded. Only overwrite what was supplied, so the
                # FAILED call cannot erase what COMPLETED recorded.
                record.remote_path = str(remote_path)
                record.client_name = client_name
                if year is not None:
                    record.year = year
                if month is not None:
                    record.month = month
                if state is not None:
                    record.state = state
                if group is not None:
                    record.group = group

            record.status = status
            record.last_synced = datetime.now(timezone.utc).replace(tzinfo=None)
            session.commit()

    @_sync_aware
    async def download(
        self,
        file: BaseRemoteFile,
        token: str | None = None,
        callback: Callable | None = None,
        timeout: float | None = None,
    ) -> BaseLocalFile:
        """Download a remote file and return a local file handle.

        Skips re-download if a matching local copy already exists.
        When no *callback* is supplied and progress bars are enabled,
        a ``tqdm`` bar is shown automatically.

        Parameters
        ----------
        file : BaseRemoteFile
            The remote file to download.
        token : str, optional
            Access token for authenticated clients (e.g. DadosGov).
        callback : Callable, optional
            Progress callback invoked during the download.
        timeout : float, optional
            Maximum seconds to wait for the download. ``None`` (default)
            means no timeout.

        Returns
        -------
        BaseLocalFile
            The downloaded file wrapped in the appropriate handler.

        Raises
        ------
        ValueError
            If the file's client is not recognised.
        RuntimeError
            If the download fails for any reason.
        """

        from pysus.api.extensions import ExtensionFactory
        from pysus.api.progress import get_progress_callback

        if callback is None:
            callback = get_progress_callback(desc=file.basename)

        existing_local = await self.get_local_file(file)
        if existing_local and existing_local.path.exists():
            if existing_local.size == file.size:
                return existing_local
            await self._delete_record(str(existing_local.path))
            existing_local.path.unlink(missing_ok=True)

        client_name = file.client.name.lower()
        remote_path = file.path
        local_path = self._get_dest_path(file)

        local_path.parent.mkdir(parents=True, exist_ok=True)

        await self._update_state(
            local_path,
            str(remote_path),
            client_name,
            DownloadStatus.DOWNLOADING,
        )

        client: DuckLake | FTPClient | DadosGovClient

        try:
            if client_name == "ducklake":
                client = await self.get_ducklake()
            elif client_name == "ftp":
                client = await self.get_ftp()
            elif client_name == "dadosgov":
                client = await self.get_dadosgov(token)
            else:
                raise ValidationError(
                    f"No download logic for client: {client_name}.\n"
                    "Hint: valid clients are 'ducklake', 'ftp', "
                    "and 'dadosgov'."
                )

            if timeout is not None:
                with anyio.fail_after(timeout):
                    await client.download(file, local_path, callback)
            else:
                await client.download(file, local_path, callback)

            await self._update_state(
                local_path=local_path,
                remote_path=str(remote_path),
                client_name=client_name,
                status=DownloadStatus.COMPLETED,
                year=file.year,
                month=file.month,
                state=file.state,
                group=getattr(file.group, "name", None),
            )
            if hasattr(callback, "close"):
                callback.close()  # type: ignore[union-attr]
            return await ExtensionFactory.instantiate(local_path)

        except Exception as e:  # noqa
            import traceback

            traceback.print_exc()

            if hasattr(callback, "close"):
                callback.close()  # type: ignore[union-attr]
            await self._update_state(
                local_path,
                str(remote_path),
                client_name,
                DownloadStatus.FAILED,
            )
            local_path.unlink(missing_ok=True)
            raise DownloadError(
                f"Unexpected error downloading {file.basename}: {e}.\n"
                "Hint: check your network connection and disk space. "
                "If the error is transient, try again."
            ) from e

    @_sync_aware
    async def _delete_record(self, path: str):
        """Delete a LocalFileState record from the database."""

        with self.Session() as session:
            record = session.query(LocalFileState).filter_by(path=path).first()
            if record:
                session.delete(record)
                session.commit()

    @_sync_aware
    async def download_to_parquet(
        self,
        file: BaseRemoteFile,
        token: str | None = None,
        callback: Callable[[int, int], None] | None = None,
        timeout: float | None = None,
        add_dv: bool = True,
    ) -> Parquet:
        """Download a file and convert it to Parquet format.

        Parameters
        ----------
        file : BaseRemoteFile
            The remote file to download and convert.
        token : str, optional
            Access token for authenticated clients.
        callback : Callable[[int, int], None], optional
            Progress callback.
        timeout : float, optional
            Maximum seconds to wait for the download.
        add_dv : bool, optional
            Whether to apply the IBGE verification digit on load
            (default True).

        Returns
        -------
        Parquet
            The converted Parquet file handler.

        Raises
        ------
        NotImplementedError
            If the downloaded file type cannot be converted to Parquet.
        """

        local_file = await self.download(
            file=file,
            token=token,
            callback=callback,
            timeout=timeout,
        )

        if hasattr(local_file, "to_parquet"):
            original_path = local_file.path
            parquet_file = await local_file.to_parquet(
                callback=callback,
            )
            parquet_file.add_dv = add_dv

            await self._update_state(
                local_path=parquet_file.path,
                remote_path=str(file.path),
                client_name=file.client.name.lower(),
                status=DownloadStatus.COMPLETED,
                year=file.year,
                month=file.month,
                state=file.state,
                group=getattr(file.group, "name", None),
            )

            if original_path.exists() and original_path != parquet_file.path:
                original_path.unlink()
                await self._delete_record(str(original_path))

            return parquet_file

        raise FormatError(
            f"{local_file} can't be converted to Parquet.\n"
            "Hint: supported formats are DBF, DBC, CSV, "
            "and ZIP archives containing tabular data."
        )

    def get_local_hierarchy(self):
        """Build a nested dict of cached files grouped by client and dataset.

        Returns
        -------
        dict
            Nested dict keyed by
            ``{client: {dataset: {group: [files]}}}``.
        """

        with self.Session() as session:
            records = session.query(LocalFileState).all()

        hierarchy = {}
        for r in records:
            client = r.client_name.upper()
            path_obj = Path(str(r.path))
            parts = path_obj.parts

            dataset = parts[-2] if len(parts) > 2 else "Other"
            has_group = getattr(r, "group", None) is not None

            # _get_dest_path nests as
            # downloads/<client>/<dataset>/<group>/<name> when the file
            # has a group and downloads/<client>/<dataset>/<name>
            # otherwise, so the dataset sits one level further in for a
            # grouped file. The two cases were swapped, which put grouped
            # files under their group name and ungrouped files under the
            # client name.
            if path_obj.is_file() and len(parts) > 3:
                dataset = parts[-3] if has_group else parts[-2]

            client_dict = hierarchy.setdefault(client, {})
            ds_dict = client_dict.setdefault(dataset, {})
            group_list = ds_dict.setdefault(r.group or "", [])

            group_list.append(
                {
                    "name": path_obj.name,
                    "status": r.status,
                    "path": r.path,
                    "record": r,
                }
            )
        return hierarchy

    def get_completed_remote_paths(self) -> set[str]:
        """Return remote paths for all successfully downloaded files."""

        with self.Session() as session:
            records = (
                session.query(LocalFileState.remote_path)
                .filter(LocalFileState.status == DownloadStatus.COMPLETED)
                .all()
            )
            return {str(r.remote_path) for r in records}

    @_sync_aware
    async def query(
        self,
        client: Origin | None = None,
        dataset: str | list[str] | None = None,
        group: str | list[str] | None = None,
        state: str | list[str] | None = None,
        year: int | list[int] | None = None,
        month: int | list[int] | None = None,
        as_dataframe: bool = False,
        columns: list[str] | None = None,
        dtypes: dict[str, str] | None = None,
    ) -> list[BaseRemoteFile] | pd.DataFrame:
        """Query available datasets through the DuckLake catalog.

        Parameters
        ----------
        client : Origin, optional
            Source client to filter by.
        dataset : str or list of str, optional
            Dataset name(s) to filter by.
        group : str or list of str, optional
            Group name pattern(s) to filter by (case-insensitive ILIKE).
        state : str or list of str, optional
            Two-letter state code(s) to filter by.  National files are also
            returned, except in SIM and SINASC when every requested state
            has its own file for the year, because there they repeat the
            same records.
        year : int or list of int, optional
            Year(s) to filter by.
        month : int or list of int, optional
            Month(s) to filter by.
        as_dataframe : bool, optional
            When ``True``, downloads all matching files, converts them
            to Parquet, and returns a single concatenated DataFrame.
            Default ``False``.
        columns : list of str, optional
            Subset of column names to keep when ``as_dataframe=True``.
        dtypes : dict, optional
            Override column types when ``as_dataframe=True``.
            Keys are column names, values are dtype strings.

        Returns
        -------
        list or DataFrame
            List of matching File objects, or a DataFrame if
            ``as_dataframe=True``.
        """
        if self._ducklake is None:
            await self.get_ducklake()

        if self._ducklake is None:
            raise ConnectionError(
                "Could not connect to PySUS S3 bucket.\n"
                "Hint: check your network connection and ensure S3 "
                "endpoints are not blocked by a firewall or proxy."
            )

        all_datasets = await self._ducklake.datasets()

        if dataset:
            target_names = (
                [dataset.lower()]
                if isinstance(dataset, str)
                else [d.lower() for d in dataset]
            )
            target_datasets = [
                d for d in all_datasets if d.name.lower() in target_names
            ]
        else:
            target_datasets = all_datasets

        files: list[BaseRemoteFile] = []
        for ds in target_datasets:
            ds_files = await ds.query(
                group=group,
                state=state,
                year=year,
                month=month,
            )

            if client:
                prefix = f"public/data/{client.lower()}/"
                ds_files = [
                    f
                    for f in ds_files
                    if str(f.path).replace("\\", "/").startswith(prefix)
                ]

            # After the client filter: a DadosGov-only query has no state
            # files, and must keep returning the national one.
            files.extend(_drop_national_copies(ds.name, ds_files, state))

        if not as_dataframe:
            return files

        if not files:
            return pd.DataFrame()

        import asyncio as _asyncio

        sem = _asyncio.Semaphore(3)

        async def _dl(f: BaseRemoteFile):
            async with sem:
                return await self.download_to_parquet(f)

        downloaded = await _asyncio.gather(*[_dl(f) for f in files])
        paths = [p.path for p in downloaded if p is not None]
        if not paths:
            return pd.DataFrame()

        df = self.read_parquet(paths, add_dv=True)
        if not isinstance(df, pd.DataFrame):
            df = df.df()  # type: ignore[union-attr]

        if columns:
            df = df[[c for c in columns if c in df.columns]]

        if dtypes:
            for col, dtype in dtypes.items():
                if col in df.columns:
                    try:
                        df[col] = df[col].astype(dtype)
                    except (ValueError, TypeError):
                        pass

        return df

    def read_parquet(
        self,
        paths: list[Path],
        sql: str | None = None,
        mode: Literal["union", "intersection", "strict"] = "union",
        add_dv: bool = True,
    ) -> "DuckDBPyConnection | pd.DataFrame":
        """Read Parquet files with optional schema handling and SQL filter.

        Parameters
        ----------
        paths : list of Path
            One or more Parquet file paths to read.
        sql : str, optional
            Optional SQL filter expression applied to the result.
        mode : {"union", "intersection", "strict"}, optional
            Schema resolution mode (default ``"union"``).
        add_dv : bool, optional
            When True, automatically applies the IBGE verification digit to
            municipality code columns. If matching columns are found, a
            DataFrame is returned instead of a ``DuckDBPyConnection``.

        Returns
        -------
        DuckDBPyConnection or pd.DataFrame
            The query result.

        Raises
        ------
        ValueError
            If no paths are provided, or if the schema mode is ``"strict"``
            and the files have differing schemas.
        """

        from pysus.api.utils import add_dv as _add_dv_fn
        from pysus.api.utils import is_geocode_column

        if not paths:
            raise ValidationError(
                "No paths provided.\n"
                "Hint: pass at least one path to read_parquet(), "
                "e.g. read_parquet([path1, path2])."
            )

        def get_columns(path: Path) -> set[tuple[str, str]]:
            """Return the schema of a Parquet file as (name, type) pairs."""
            result = duckdb.execute(f"SELECT * FROM '{path}' LIMIT 0")
            return {(col[0], str(col[1])) for col in result.description}

        if len(paths) == 1:
            query = f"SELECT * FROM '{paths[0]}'"
        else:
            paths_str = ", ".join(f"'{p}'" for p in paths)
            query = f"SELECT * FROM read_parquet([{paths_str}])"

        schemas = [get_columns(p) for p in paths]
        common_columns = set.intersection(*schemas) if schemas else set()

        if mode == "strict":
            for i, schema in enumerate(schemas):
                if schema != schemas[0]:
                    raise ValidationError(
                        f"Schema mismatch: file {i} has columns "
                        f"{[c[0] for c in schema]}, "
                        f"expected {[c[0] for c in schemas[0]]}.\n"
                        "Hint: use mode='union' to merge columns "
                        "or mode='intersection' to keep common ones."
                    )

        elif mode == "intersection":
            if not common_columns:
                return duckdb.execute("SELECT * WHERE 1=0")
            cols = ", ".join(f'"{c[0]}"' for c in sorted(common_columns))
            paths_str = ", ".join(f"'{p}'" for p in paths)
            query = f"SELECT {cols} FROM read_parquet([{paths_str}])"

        else:
            paths_str = ", ".join(f"'{p}'" for p in paths)
            query = (
                f"SELECT * FROM read_parquet([{paths_str}], union_by_name=True)"
            )

        if sql:
            if sql.upper().startswith("SELECT"):
                query = sql.replace("FROM t", f"FROM ({query}) AS t")
            else:
                query = f"SELECT {sql} FROM ({query}) AS t"

        base = duckdb.execute(query)

        if not add_dv:
            return base

        geocode_cols = [
            col[0] for col in base.description if is_geocode_column(col[0])
        ]
        if not geocode_cols:
            return base

        try:
            duckdb.create_function(
                "__pysus_add_dv",
                _add_dv_fn,
                null_handling=func.SPECIAL,
            )  # type: ignore
        except duckdb.NotImplementedException:
            pass
        selects = [
            (
                f'__pysus_add_dv("{c[0]}") AS "{c[0]}"'
                if c[0] in geocode_cols
                else f'"{c[0]}"'
            )
            for c in base.description
        ]
        query = f"SELECT {', '.join(selects)} FROM ({query}) AS _t"
        return duckdb.execute(query)
