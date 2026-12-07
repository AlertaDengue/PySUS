Release Notes
---

## [2.12.4](https://github.com/AlertaDengue/PySUS/compare/2.12.3...2.12.4) (2026-12-07)

### Bug Fixes

* **dbf:** skip all-deleted chunks in stream_dbf_fast ([#393](https://github.com/AlertaDengue/PySUS/issues/393)) ([4a5f286](https://github.com/AlertaDengue/PySUS/commit/4a5f286924b6da8b7b5a4af3a5671e5f7746c2f6))

## [2.12.3](https://github.com/AlertaDengue/PySUS/compare/2.12.2...2.12.3) (2026-11-23)

### Bug Fixes

* **dbf:** detect the text encoding from the DBF header ([#389](https://github.com/AlertaDengue/PySUS/issues/389)) ([1486990](https://github.com/AlertaDengue/PySUS/commit/1486990780fa13b0885168c00f9789c21649d5a8)), closes [#382](https://github.com/AlertaDengue/PySUS/issues/382)

### Performance Improvements

* **dbf:** decode DBF columns in bulk to remove encoding overhead ([#390](https://github.com/AlertaDengue/PySUS/issues/390)) ([17380ce](https://github.com/AlertaDengue/PySUS/commit/17380cec7ad239e18b08fdd124c298aa329d34ee))

## [2.12.2](https://github.com/AlertaDengue/PySUS/compare/2.12.1...2.12.2) (2026-11-17)

### Bug Fixes

* **catalog:** include NULL group_id files in group queries ([#380](https://github.com/AlertaDengue/PySUS/issues/380)) ([#386](https://github.com/AlertaDengue/PySUS/issues/386)) ([7b515b8](https://github.com/AlertaDengue/PySUS/commit/7b515b8ebf345e273733e97f0d8db19e1aeb231f))

## [2.12.1](https://github.com/AlertaDengue/PySUS/compare/2.12.0...2.12.1) (2026-11-16)

### Bug Fixes

* **api:** fail closed on truncated or malformed DBF/DBC files ([#385](https://github.com/AlertaDengue/PySUS/issues/385)) ([c4f0cc0](https://github.com/AlertaDengue/PySUS/commit/c4f0cc04ca954335fca43bfa2597f921eb67f62e))

## [2.12.0](https://github.com/AlertaDengue/PySUS/compare/2.11.7...2.12.0) (2026-11-16)

### Features

* **metadata:** document curated CNES ST fields ([#383](https://github.com/AlertaDengue/PySUS/issues/383)) ([316b5fc](https://github.com/AlertaDengue/PySUS/commit/316b5fca7c7d1270c47affc06075da73a6bdae30))
* **web:** keep download actions discoverable ([#338](https://github.com/AlertaDengue/PySUS/issues/338)) ([3a639a0](https://github.com/AlertaDengue/PySUS/commit/3a639a0a6b3ca927ed89e0e2de4b19b852208f77))

### Bug Fixes

* **ci:** validate commit messages for semantic-release ([#379](https://github.com/AlertaDengue/PySUS/issues/379)) ([020da74](https://github.com/AlertaDengue/PySUS/commit/020da74672de48a95880b48701f7c1a6f6c7917a))
* **cli:** make `pysus ftp files` and `download` work ([#354](https://github.com/AlertaDengue/PySUS/issues/354)) ([f19b6f2](https://github.com/AlertaDengue/PySUS/commit/f19b6f29a1502a2770fed0f00b7da4981621b121))

## [2.11.7](https://github.com/AlertaDengue/PySUS/compare/2.11.6...2.11.7) (2026-10-07)

### Bug Fixes

* **models:** never convert a file onto the file being read ([#356](https://github.com/AlertaDengue/PySUS/issues/356)) ([29c8f98](https://github.com/AlertaDengue/PySUS/commit/29c8f98f8a2dd96f7ba235c510de19475d078f76))

## [2.11.6](https://github.com/AlertaDengue/PySUS/compare/2.11.5...2.11.6) (2026-10-02)

### Bug Fixes

* **cli:** use the resolved token and the real API in `pysus dadosgov download` ([#355](https://github.com/AlertaDengue/PySUS/issues/355)) ([80a744c](https://github.com/AlertaDengue/PySUS/commit/80a744c6f28810301b90361bd7abfd10aeb46265))
* **dadosgov:** read the total size from Content-Range on ranged GETs ([#352](https://github.com/AlertaDengue/PySUS/issues/352)) ([0f8eff3](https://github.com/AlertaDengue/PySUS/commit/0f8eff3989c0566e0135cab9013089b4c53c21d7))
* **diff:** correct row counts and NULL comparison in DataFrame diffs ([#349](https://github.com/AlertaDengue/PySUS/issues/349)) ([0e999eb](https://github.com/AlertaDengue/PySUS/commit/0e999eb77649c35a4e7a7720f06260efefb02abd))
* **extensions:** tag each file with its real format ([#357](https://github.com/AlertaDengue/PySUS/issues/357)) ([f868bc1](https://github.com/AlertaDengue/PySUS/commit/f868bc19a93d7c3a2216581074e204ea646222ee))

## [2.11.5](https://github.com/AlertaDengue/PySUS/compare/2.11.4...2.11.5) (2026-10-01)

### Bug Fixes

* **ftp:** reconnect stale pooled sessions before downloading ([#364](https://github.com/AlertaDengue/PySUS/issues/364)) ([ba2ddf9](https://github.com/AlertaDengue/PySUS/commit/ba2ddf9c84afc1ef953eaf2c6df869f537360e80))

## [2.11.4](https://github.com/AlertaDengue/PySUS/compare/2.11.3...2.11.4) (2026-10-01)

### Bug Fixes

* **client:** persist file metadata on the second _update_state call ([#358](https://github.com/AlertaDengue/PySUS/issues/358)) ([39bbf8b](https://github.com/AlertaDengue/PySUS/commit/39bbf8bf25573caed1fd5d3e677225221011b94d))
* **client:** pick the right path level for the dataset in get_local_hierarchy ([#359](https://github.com/AlertaDengue/PySUS/issues/359)) ([3a8d33c](https://github.com/AlertaDengue/PySUS/commit/3a8d33ca1a117733c70a890685f1d9f517f296c5))

## [2.11.3](https://github.com/AlertaDengue/PySUS/compare/2.11.2...2.11.3) (2026-09-28)

### Bug Fixes

* improve metadata group discovery and loading ([#348](https://github.com/AlertaDengue/PySUS/issues/348)) ([0048008](https://github.com/AlertaDengue/PySUS/commit/0048008fe9c837400d160075850a93d2b0b65a18))

## [2.11.2](https://github.com/AlertaDengue/PySUS/compare/2.11.1...2.11.2) (2026-09-01)

### Bug Fixes

* **web:** preserve native directory picker values ([#336](https://github.com/AlertaDengue/PySUS/issues/336)) ([34878a8](https://github.com/AlertaDengue/PySUS/commit/34878a8f664ea3c87cc6ef2f1f68363d2a1ecdf8))

## [2.11.1](https://github.com/AlertaDengue/PySUS/compare/2.11.0...2.11.1) (2026-09-01)

### Bug Fixes

* **catalog:** clear file_columns before rewriting an existing file row ([#341](https://github.com/AlertaDengue/PySUS/issues/341)) ([2cef688](https://github.com/AlertaDengue/PySUS/commit/2cef688d2029055918762067302442634983a734))

## [2.11.0](https://github.com/AlertaDengue/PySUS/compare/2.10.7...2.11.0) (2026-09-01)

### Features

* split the sources in modules so it become very verbose the source of the database ([#339](https://github.com/AlertaDengue/PySUS/issues/339)) ([38f4152](https://github.com/AlertaDengue/PySUS/commit/38f4152f0f4c8cd1e77c7c8b8a194c8e11f2c215))

## [2.10.7](https://github.com/AlertaDengue/PySUS/compare/2.10.6...2.10.7) (2026-08-31)

### Performance Improvements

* **dbf:** reduce per-value decoding overhead ([#337](https://github.com/AlertaDengue/PySUS/issues/337)) ([b1be573](https://github.com/AlertaDengue/PySUS/commit/b1be57342abdac43fa88fe0790576924edabb2cc))

## [2.10.6](https://github.com/AlertaDengue/PySUS/compare/2.10.5...2.10.6) (2026-08-28)

### Bug Fixes

* fix readthedocs build ([#335](https://github.com/AlertaDengue/PySUS/issues/335)) ([fdc8616](https://github.com/AlertaDengue/PySUS/commit/fdc86163b720f043fdb59535b2557a4844a6bba1))

## [2.10.5](https://github.com/AlertaDengue/PySUS/compare/2.10.4...2.10.5) (2026-08-27)

### Bug Fixes

* remove VIGILANCIAMEIOAMBIENTE database due to unavibilty ([#332](https://github.com/AlertaDengue/PySUS/issues/332)) ([f0ab718](https://github.com/AlertaDengue/PySUS/commit/f0ab718e9c99785b309737dc85ce6b60134547d4))

## [2.10.4](https://github.com/AlertaDengue/PySUS/compare/2.10.3...2.10.4) (2026-08-26)

### Bug Fixes

* include more SIA groups ([#331](https://github.com/AlertaDengue/PySUS/issues/331)) ([e1dd1b5](https://github.com/AlertaDengue/PySUS/commit/e1dd1b52936ae565bd509ea17b05bf33f4c8676b))

## [2.10.3](https://github.com/AlertaDengue/PySUS/compare/2.10.2...2.10.3) (2026-08-25)

### Bug Fixes

* correct SIM metadata source and descriptions ([#327](https://github.com/AlertaDengue/PySUS/issues/327)) ([7bbd771](https://github.com/AlertaDengue/PySUS/commit/7bbd771b4651782398b8135bbb5024129121e96c))

## [2.10.2](https://github.com/AlertaDengue/PySUS/compare/2.10.1...2.10.2) (2026-08-25)

### Bug Fixes

* reinclude some sinan metadata missging when parsing the tarballs ([#328](https://github.com/AlertaDengue/PySUS/issues/328)) ([796bfa0](https://github.com/AlertaDengue/PySUS/commit/796bfa07ef7d0bf57c94f316ac5bf095a0ccf8e8))

## [2.10.1](https://github.com/AlertaDengue/PySUS/compare/2.10.0...2.10.1) (2026-08-25)

### Bug Fixes

* include a management cli command to sync and check databasese on s3 ([#326](https://github.com/AlertaDengue/PySUS/issues/326)) ([0476060](https://github.com/AlertaDengue/PySUS/commit/047606017b35615f678960290ef039938e061791))

## [2.10.0](https://github.com/AlertaDengue/PySUS/compare/2.9.0...2.10.0) (2026-08-24)

### Features

* add SIM death-certificate column metadata ([#322](https://github.com/AlertaDengue/PySUS/issues/322)) ([88eb8b8](https://github.com/AlertaDengue/PySUS/commit/88eb8b813603accc4f7b9a8e4ce2856a630dafca))
* first-run experience and friendly error messages ([#321](https://github.com/AlertaDengue/PySUS/issues/321)) ([606430e](https://github.com/AlertaDengue/PySUS/commit/606430e110da4c4ebed5fb8d1336dafa7d26321e)), closes [#320](https://github.com/AlertaDengue/PySUS/issues/320)
* OpenDataSUS catalog client and unified metadata layer ([#320](https://github.com/AlertaDengue/PySUS/issues/320)) ([b6f7580](https://github.com/AlertaDengue/PySUS/commit/b6f7580936a994d480838d0062d8e5bfa8f14ec2))

### Bug Fixes

* install conventional-changelog-writer v9 ([#323](https://github.com/AlertaDengue/PySUS/issues/323)) ([5e0b0d9](https://github.com/AlertaDengue/PySUS/commit/5e0b0d9345799c35e8bce46633c5b276b2ca18b9))
* release ([#325](https://github.com/AlertaDengue/PySUS/issues/325)) ([05d7e27](https://github.com/AlertaDengue/PySUS/commit/05d7e27764fcd42e2ab1b034e161ec9a004657d5))
* remove release cmds from makefile ([#324](https://github.com/AlertaDengue/PySUS/issues/324)) ([a8d3eb6](https://github.com/AlertaDengue/PySUS/commit/a8d3eb62ab8ecc04f08edb8ce98e6e799f5c70b6))

## [2.9.0](https://github.com/AlertaDengue/PySUS/compare/2.8.0...2.9.0) (2026-08-19)

### Features

* **metadata:** unified metadata layer (`MetadataBag`, `MetadataExtractor`) with per-client extractors for FTP, DadosGov, DuckLake and Saude; every remote entity now exposes a merged `.metadata` bag
* **saude:** add OpenDataSUS catalog client (`pysus.api.saude`) with Next.js buildId discovery, catalog listing, full CKAN package metadata and resource downloads (stage 1 of the dadosabertos.saude.gov.br integration)
* **saude:** add source-scoped dataset registry — 19 `DatasetSpec` entries for all SUS themes (arboviroses, CNES, SISAGUA, etc.) with DEMAS endpoint mapping; `SaudeDataset`/`SaudeGroup`/`SaudeFile` models with metadata extractors
* **saude:** add DEMAS REST query path — `EndpointSpec`, `iter_rows()` async paginator, `endpoints_from_swagger()` parser; `SaudeEndpointFile` persists paginated JSON endpoints as JSONL
* **saude:** add `JSONL` file type — load, stream, columns, rows with auto-detection; registered in `ExtensionFactory`
* **saude:** integrate into inventory + compare pipeline — `Inventory._collect_saude()`, `stem_of()` cross-origin identity, `"saude"` as 4th origin in `DOWNLOAD_PRIORITY`
* **saude:** integrate into sync engine — `upload_file()`/`_download_raw_with_retry()` widened to `BaseRemoteFile`, origin branches wired, `--saude-only` CLI flag, `origins` filter on `SyncEngine.run()`
* **saude:** DuckLake catalog integration — `DuckDataset.query()` state=NULL fix for national-only files, per-dataset catalogs auto-created via `CatalogWriter`

## [2.8.0](https://github.com/AlertaDengue/PySUS/compare/2.7.0...2.8.0) (2026-08-14)

## [2.7.0](https://github.com/AlertaDengue/PySUS/compare/2.6.5...2.7.0) (2026-07-13)

## [2.6.5](https://github.com/AlertaDengue/PySUS/compare/2.6.4...2.6.5) (2026-07-09)

## [2.6.4](https://github.com/AlertaDengue/PySUS/compare/2.6.3...2.6.4) (2026-07-08)

## [2.6.3](https://github.com/AlertaDengue/PySUS/compare/2.6.2...2.6.3) (2026-07-06)

## [2.6.2](https://github.com/AlertaDengue/PySUS/compare/2.6.1...2.6.2) (2026-07-06)

## [2.6.1](https://github.com/AlertaDengue/PySUS/compare/2.6.0...2.6.1) (2026-07-03)

## [2.6.0](https://github.com/AlertaDengue/PySUS/compare/2.5.0...2.6.0) (2026-07-03)

## [2.5.0](https://github.com/AlertaDengue/PySUS/compare/2.4.0...2.5.0) (2026-07-02)

## [2.4.0](https://github.com/AlertaDengue/PySUS/compare/2.3.0...2.4.0) (2026-06-26)

### Features

* **deps:** update numpy version ([#293](https://github.com/AlertaDengue/PySUS/issues/293)) ([7a1e73b](https://github.com/AlertaDengue/PySUS/commit/7a1e73bf5d97e1086af4b4d7b3d1f2db762ec661))

## [2.3.0](https://github.com/AlertaDengue/PySUS/compare/2.2.0...2.3.0) (2026-06-14)

### Features

* **ducklake:** split the catalog.db into individual files for each dataset ([#279](https://github.com/AlertaDengue/PySUS/issues/279)) ([714edad](https://github.com/AlertaDengue/PySUS/commit/714edad4658e1fae93f7ddf7e10baebcf21945f8))
* improve ducklake api struture ([#283](https://github.com/AlertaDengue/PySUS/issues/283)) ([2ee7b70](https://github.com/AlertaDengue/PySUS/commit/2ee7b70cb49d3235e879f108c58e90e821201840))

## [2.2.0](https://github.com/AlertaDengue/PySUS/compare/2.1.0...2.2.0) (2026-05-26)

### Features

* **package:** remove the need of the libffi-dev requirement on pyreaddbc ([#278](https://github.com/AlertaDengue/PySUS/issues/278)) ([5f8269f](https://github.com/AlertaDengue/PySUS/commit/5f8269f8d286a898ee27fc5cdafcc9a522030ef1))

## [2.1.0](https://github.com/AlertaDengue/PySUS/compare/2.0.4...2.1.0) (2026-05-22)

### Features

* include the 'client' field in the querying and prioritize FTP client ([#273](https://github.com/AlertaDengue/PySUS/issues/273)) ([448c543](https://github.com/AlertaDengue/PySUS/commit/448c5434a68c53e6baa980aa5350a90c6d179f8c))

### Bug Fixes

* **dadosgov:** include group aliases on DadosGov to link files with FTP ([#272](https://github.com/AlertaDengue/PySUS/issues/272)) ([6aca1bd](https://github.com/AlertaDengue/PySUS/commit/6aca1bd56498516e38d8183558ce5d5fb7de4912))

## [2.0.4](https://github.com/AlertaDengue/PySUS/compare/2.0.3...2.0.4) (2026-05-18)

### Bug Fixes

* **docker:** simplify docker instalation & some fixes ([#266](https://github.com/AlertaDengue/PySUS/issues/266)) ([8eb7d9f](https://github.com/AlertaDengue/PySUS/commit/8eb7d9f9151a6383fb25b572643ef9f72765b586))

## [2.0.3](https://github.com/AlertaDengue/PySUS/compare/2.0.2...2.0.3) (2026-05-15)

### Bug Fixes

* **parquet:** include parsings to parquet reading ([#265](https://github.com/AlertaDengue/PySUS/issues/265)) ([790c387](https://github.com/AlertaDengue/PySUS/commit/790c3870d2fa815e99e7e3b8583226bbc7bc4ce5))

## [2.0.2](https://github.com/AlertaDengue/PySUS/compare/2.0.1...2.0.2) (2026-05-13)

### Bug Fixes

* **sinan:** fix group on ducklake query ([#263](https://github.com/AlertaDengue/PySUS/issues/263)) ([a3baa7b](https://github.com/AlertaDengue/PySUS/commit/a3baa7bfda1424cdba0d92e39626465ef2c72f5f))

## [2.0.1](https://github.com/AlertaDengue/PySUS/compare/2.0.0...2.0.1) (2026-05-05)

### Bug Fixes

* include group on sinan listing ([#259](https://github.com/AlertaDengue/PySUS/issues/259)) ([e7d2117](https://github.com/AlertaDengue/PySUS/commit/e7d211734ab5c40812f98ad1659a36822f5874ae))

## [2.0.0](https://github.com/AlertaDengue/PySUS/compare/1.0.1...2.0.0) (2026-05-05)

### ⚠ BREAKING CHANGES

* v2

* chore: include a file listing on _impl

* chore: retry downloading catalog if it fail

* tests: include more tests
* version 2.0.0

* remove circular imports

* move individual database files to databases.py

* normalize FileDescription to prepare for ducklake implementation

* start building the dadosgov models to extract & describe the files within the datasets
* refactor local data files; implement groups for pysus dep; async everything

* refactor(ducklake): implement abstract classes on the ducklake api classes

* refactor(ducklake): implement abstract classes on the ducklake api classes

* refactor(ftp): implement base models to ftp api

* finish implementing it on all ftp databases

* include some tests

* update tqdm

* implement interfaces on dadosgov modules

* create a PySUS orchestrator that will be a bridge between remote clients and local files

* clean package/prepare to v2 release; start refining tui

* restric dependency import error only to DBC

* start testing the programatically upload of the files on s3

* fix all the mypy linting errors

* include more tests now that catalog.db is filled

* fix tests

### Features

* include a python API to dados.gov.br API ([#241](https://github.com/AlertaDengue/PySUS/issues/241)) ([f20a1c9](https://github.com/AlertaDengue/PySUS/commit/f20a1c99ef3ad7962ba5366d657a1638b24e3d8d))
* include the simple implementation & update docs ([#256](https://github.com/AlertaDengue/PySUS/issues/256)) ([711af95](https://github.com/AlertaDengue/PySUS/commit/711af95e915b9066ab2b87755657ba7f3be3336e))

## [1.0.1](https://github.com/AlertaDengue/PySUS/compare/1.0.0...1.0.1) (2026-02-19)

### Bug Fixes

* **release:** reinclude poetry install w/o full conda install on release.yaml ([#238](https://github.com/AlertaDengue/PySUS/issues/238)) ([d173ff6](https://github.com/AlertaDengue/PySUS/commit/d173ff6a2412b096d7501603d4d69b3b4a9e4bb8))
* **release:** update node dep on release.yaml ([#236](https://github.com/AlertaDengue/PySUS/issues/236)) ([caefbeb](https://github.com/AlertaDengue/PySUS/commit/caefbeb369fb9d13c37f30757c96abf47623a16d))

## [1.0.0](https://github.com/AlertaDengue/PySUS/compare/0.15.0...1.0.0) (2025-06-11)

### ⚠ BREAKING CHANGES

* **package:** release for py3.13 (#223)

### Features

* **package:** release for py3.13 ([#223](https://github.com/AlertaDengue/PySUS/issues/223)) ([c6008f4](https://github.com/AlertaDengue/PySUS/commit/c6008f41b55bc65e98b45adcbb6e8f304732928e))

## [0.15.0](https://github.com/AlertaDengue/PySUS/compare/0.14.3...0.15.0) (2024-12-03)

### Features

* **package:** bump version to 0.15.0 ([#216](https://github.com/AlertaDengue/PySUS/issues/216)) ([8ed64be](https://github.com/AlertaDengue/PySUS/commit/8ed64be381531306152edf0aa7c57711fff4b293))

## [0.14.3](https://github.com/AlertaDengue/PySUS/compare/0.14.2...0.14.3) (2024-07-31)

### Bug Fixes

* **release:** bump version on PyPI to 0.14.3 ([#204](https://github.com/AlertaDengue/PySUS/issues/204)) ([7122019](https://github.com/AlertaDengue/PySUS/commit/7122019a5278976bb659768360e141ba405b2c5d))

## [0.14.2](https://github.com/AlertaDengue/PySUS/compare/0.14.1...0.14.2) (2024-07-31)

### Bug Fixes

* **release:** bump version on PyPI ([#203](https://github.com/AlertaDengue/PySUS/issues/203)) ([7d800fa](https://github.com/AlertaDengue/PySUS/commit/7d800fa4399854f161e6d4a1a527299e5b6e3d70))

## [0.14.1](https://github.com/AlertaDengue/PySUS/compare/0.14.0...0.14.1) (2024-07-16)

### Bug Fixes

* **SIA:** handle file_N.dbf files on SIA database ([#200](https://github.com/AlertaDengue/PySUS/issues/200)) ([997b419](https://github.com/AlertaDengue/PySUS/commit/997b41939bc80ce371fb433fb03b9eed18e358ea))

## [0.14.0](https://github.com/AlertaDengue/PySUS/compare/0.13.1...0.14.0) (2024-04-16)


### Features

* **IBGE:** continue work of AlertaDengue [#192](https://github.com/AlertaDengue/PySUS/issues/192) ([#193](https://github.com/AlertaDengue/PySUS/issues/193)) ([b3540d7](https://github.com/AlertaDengue/PySUS/commit/b3540d71b528b2eb2c57f3521c1032a341d8a8ef))

## [0.13.1](https://github.com/AlertaDengue/PySUS/compare/0.13.0...0.13.1) (2024-01-12)


### Bug Fixes

* **release:** update node version on release.yaml ([#186](https://github.com/AlertaDengue/PySUS/issues/186)) ([0313b79](https://github.com/AlertaDengue/PySUS/commit/0313b796cb5b04e60a7adcca40d6a5d92af95444))

## [0.13.0](https://github.com/AlertaDengue/PySUS/compare/0.12.0...0.13.0) (2023-12-21)


### Features

* **PNI:** include PNI Database ([#181](https://github.com/AlertaDengue/PySUS/issues/181)) ([67fca92](https://github.com/AlertaDengue/PySUS/commit/67fca920d744f82dc760bf6217746290d15d9c96))


### Bug Fixes

* Replace applymap with map for pd.DataFrame ([#180](https://github.com/AlertaDengue/PySUS/issues/180)) ([357b7ca](https://github.com/AlertaDengue/PySUS/commit/357b7ca5498dd7030bcf31c42179ef6a197b8f38))

## [0.12.0](https://github.com/AlertaDengue/PySUS/compare/0.11.0...0.12.0) (2023-12-05)


### Features

* **deps:** Update Python version constraints to support 3.10 and 3.11 ([#179](https://github.com/AlertaDengue/PySUS/issues/179)) ([ba8b7e5](https://github.com/AlertaDengue/PySUS/commit/ba8b7e50b2dade66e6d0e4b7baaa2962f1217971))

## [0.11.0](https://github.com/AlertaDengue/PySUS/compare/0.10.3...0.11.0) (2023-12-05)


### Features

* Introduce 'data_sources' function to list supported databases ([#177](https://github.com/AlertaDengue/PySUS/issues/177)) ([5d4e3b2](https://github.com/AlertaDengue/PySUS/commit/5d4e3b2964d48e40b1fe48f3d7f80c951c9c654b))


### Bug Fixes

* Separate dependencies into groups for Poetry installation ([#175](https://github.com/AlertaDengue/PySUS/issues/175)) ([4e707bf](https://github.com/AlertaDengue/PySUS/commit/4e707bfb6dba22ea67d26e4b811049562eed2930))

## [0.10.3](https://github.com/AlertaDengue/PySUS/compare/0.10.2...0.10.3) (2023-10-19)


### Bug Fixes

* **FTP:** remove DBF from content if DBC is present ([#168](https://github.com/AlertaDengue/PySUS/issues/168)) ([82da723](https://github.com/AlertaDengue/PySUS/commit/82da723ce35d081899bbd3c90a353beedae6f2a1))

## [0.10.2](https://github.com/AlertaDengue/PySUS/compare/0.10.1...0.10.2) (2023-09-25)


### Bug Fixes

* **online_data:** remove plural variables from database calls on online_data ([#163](https://github.com/AlertaDengue/PySUS/issues/163)) ([6ecd960](https://github.com/AlertaDengue/PySUS/commit/6ecd96046799b90329d11298f8aa17f8d86d25c4))

## [0.10.1](https://github.com/AlertaDengue/PySUS/compare/0.10.0...0.10.1) (2023-09-21)


### Bug Fixes

* **sia:** handles files with final 'a', 'b' and 'c' ([#162](https://github.com/AlertaDengue/PySUS/issues/162)) ([2d8cfb2](https://github.com/AlertaDengue/PySUS/commit/2d8cfb27aae2a50ac836804ceacb88db6143134e))

## [0.10.0](https://github.com/AlertaDengue/PySUS/compare/0.9.4...0.10.0) (2023-09-19)


### Features

* **databases:** create CACHE structure to ftp Directories & add CNES database ([#152](https://github.com/AlertaDengue/PySUS/issues/152)) ([b99dd38](https://github.com/AlertaDengue/PySUS/commit/b99dd38a2bfbf286bc3061af7f9b1f3a1e40627d))
* **pbar:** include a progress bar to download and parsing data ([8cd691c](https://github.com/AlertaDengue/PySUS/commit/8cd691cc875fb46cb4aadf59e0cfb46670f4dab0))
* **struc:** database modularization and code improvement ([#137](https://github.com/AlertaDengue/PySUS/issues/137)) ([d7e6d27](https://github.com/AlertaDengue/PySUS/commit/d7e6d271838ed442e137ca788d8ade302299fc27))


### Bug Fixes

* **pyreaddbc:** update pyreaddbc to fix dbc parsing bug ([#153](https://github.com/AlertaDengue/PySUS/issues/153)) ([4c8315a](https://github.com/AlertaDengue/PySUS/commit/4c8315abbe7747f1d2f401659095431d6f8be439))
* **release:** include main branch on workflow_dispatch ([#155](https://github.com/AlertaDengue/PySUS/issues/155)) ([8f9367d](https://github.com/AlertaDengue/PySUS/commit/8f9367dbf1e3d6ade7337bc4d66a79ec29e993a1))
* **release:** update .releaserc.json ([#156](https://github.com/AlertaDengue/PySUS/issues/156)) ([f9fc7f4](https://github.com/AlertaDengue/PySUS/commit/f9fc7f4de36cc4c8a810e342f362f013bf72cacf))
* **release:** update branch from master to main on release file ([#154](https://github.com/AlertaDengue/PySUS/issues/154)) ([4600137](https://github.com/AlertaDengue/PySUS/commit/46001375393a7513b1fe816b7df3c55c2941eda0))

## [0.9.4](https://github.com/AlertaDengue/PySUS/compare/0.9.3...0.9.4) (2023-07-31)


### Bug Fixes

* **dependencies:** minor dependencies fix ([#142](https://github.com/AlertaDengue/PySUS/issues/142)) ([acbf6e0](https://github.com/AlertaDengue/PySUS/commit/acbf6e0f5dde21348723f474761f687090256258))

## [0.9.3](https://github.com/AlertaDengue/PySUS/compare/0.9.2...0.9.3) (2023-06-06)


### Bug Fixes

* **docs:** pt and pt_BR build ([12b21de](https://github.com/AlertaDengue/PySUS/commit/12b21de78a6220ca8d158a39ccd6f152f5b343e0))

## [0.9.2](https://github.com/AlertaDengue/PySUS/compare/0.9.1...0.9.2) (2023-04-20)


### Bug Fixes

* **version:** linter online_data to bump version ([#128](https://github.com/AlertaDengue/PySUS/issues/128)) ([eddb93c](https://github.com/AlertaDengue/PySUS/commit/eddb93c5094a7bfebca51d57f33fbc3891f1d54f))

## [0.9.1](https://github.com/AlertaDengue/PySUS/compare/0.9.0...0.9.1) (2023-04-12)


### Bug Fixes

* **docs:** fix docs and add test for notebooks ([ebedd2b](https://github.com/AlertaDengue/PySUS/commit/ebedd2bec2d9be58f9eb2aa5433a11d04a688379))

## [0.9.0](https://github.com/AlertaDengue/PySUS/compare/0.8.0...0.9.0) (2023-03-28)


### Features

* **sinan:** add more parsed columns to final dataframe ([cc653f0](https://github.com/AlertaDengue/PySUS/commit/cc653f0dfc4793a50ed5b76d1ed40520ae4e75f9))


### Bug Fixes

* **notebooks:** update notebooks ([12dbb16](https://github.com/AlertaDengue/PySUS/commit/12dbb16e24208f7c24b0f790259d55bcad3b4562))
* **notebook:** update download references in notebooks ([3682fe6](https://github.com/AlertaDengue/PySUS/commit/3682fe61be27235c806ec90112157b0b366bb4af))


### Performance Improvements

* **sinan:** remove unnecessary cwd's in FTP_SINAN ([#123](https://github.com/AlertaDengue/PySUS/issues/123)) ([5199685](https://github.com/AlertaDengue/PySUS/commit/519968537c6493c19e65de0e9e1856c47850e4dd))

## [0.8.0](https://github.com/AlertaDengue/PySUS/compare/0.7.0...0.8.0) (2023-03-14)


### Features

* **SINAN:** moving EGH changes to PySUS ([72f2d93](https://github.com/AlertaDengue/PySUS/commit/72f2d938e4d4b742b730d5e599564357a05825f8))

## [0.7.0](https://github.com/AlertaDengue/PySUS/compare/v0.6.4...0.7.0) (2023-02-06)


### Features

* **semantic-release:** add semantic release to the project ([#114](https://github.com/AlertaDengue/PySUS/issues/114)) ([b079089](https://github.com/AlertaDengue/PySUS/commit/b0790898785666f588e716e02acdcc536d06c2e5))


### Bug Fixes

* **sinan:** remove hardcoded data path when extracting from pysus ([#113](https://github.com/AlertaDengue/PySUS/issues/113)) ([c56d2b1](https://github.com/AlertaDengue/PySUS/commit/c56d2b1a0ecf4e0d8efa4ea76e8cae3decc788d5))
* **sm-release:** fixing wrong branch on semantic-release ([#115](https://github.com/AlertaDengue/PySUS/issues/115)) ([c22f13c](https://github.com/AlertaDengue/PySUS/commit/c22f13c9c12fa3df45045db6b9d346318a2f25ef))
