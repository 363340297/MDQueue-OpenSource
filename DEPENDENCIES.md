# 依赖来源及摘要

以下版本用于复现实测环境。外部工具和依赖单独安装，各自保留上游许可。安装前请阅读[外部组件说明](NOTICES.md)。

## 构建与运行环境

| 范围 | 观察到的版本及来源 | 使用说明 |
|---|---|---|
| 核心 wheel | 构建环境使用 Python 3.12.7、SQLite 3.45.3、pip 24.2、setuptools 75.1.0 和 wheel 0.44.0。核心未声明第三方运行时依赖 | 核对各发行包许可与构建工具内附组件。节点入口独立安装 |
| 本地合成测试 | GROMACS 2026.3-Homebrew，安装副本的 GNU LGPL 文本 SHA-256 为 `b634ab5640e258563c536e658cad87080553df6f34f62269a21d554844e58bfe` | 程序、示例水盒与力场由独立安装提供，不随项目分发 |
| 既有隔离环境 | Ubuntu Base 24.04.3 amd64，Python 3.12.3，Slurm 23.11.4-1.2ubuntu5，cgroup v2。签名核对记录涵盖基础镜像与 Ubuntu 包索引。此前独立记账环境记录 Munge 0.5.15-4ubuntu0.1 和 MariaDB（主版本 10，次版本 11，补丁 14） | 由节点管理员独立提供。每个新环境重新记录安装包、动态库、许可文本和源码来源 |
| 既有 CPU 计算引擎 | GROMACS 2026.3 源档 SHA-256 为 `1094b7bbc6a3960223827114626657110b40096cdf9598a727935fc84ebf8aa0`。既有构建为 mixed、thread-MPI、OpenMP、SSE4.1、fftpack | 不把不同平台的程序和库摘要互换。新构建单独核验 |
| 隔离测试 | QEMU 8.2.2 与 KVM | 不随项目交付 |

## 可选 AI 环境

此前 Linux x86_64 环境的 30 个 wheel 文件名和 SHA-256 已与各版本 PyPI 记录及官方文件来源比对。包含安装用 pip。该表仅标识这一环境，其他平台需要各自的锁文件。新环境须重新解析依赖、逐件核对包内说明并记录实际使用的文件。仅选装 AI 时需要 MCP。

| 文件与上游元数据 | 许可字段 | SHA-256 |
|---|---|---|
| [annotated_types-0.9.0-py3-none-any.whl](https://pypi.org/pypi/annotated_types/0.9.0/json) | MIT | `aaec44242fa1ca64010f6ee8b9f5c19108ad9d0ffed1bdf51a6676c639261ed0` |
| [anyio-4.16.0-py3-none-any.whl](https://pypi.org/pypi/anyio/4.16.0/json) | MIT | `c66ae634e0b8228396b801741beb3294326d4b6102f7bba4041c0dfb58c29026` |
| [attrs-26.1.0-py3-none-any.whl](https://pypi.org/pypi/attrs/26.1.0/json) | MIT | `c647aa4a12dfbad9333ca4e71fe62ddc36f4e63b2d260a37a8b83d2f043ac309` |
| [certifi-2026.11.20-py3-none-any.whl](https://pypi.org/pypi/certifi/2026.11.20/json) | MPL-2.0 | `7422df25243767b9877031a2248cb14d09ddac9beee846f4cef3d5c9191d488f` |
| [cffi-2.1.1-cp312-cp312-manylinux2014_x86_64.manylinux_2_17_x86_64.whl](https://pypi.org/pypi/cffi/2.1.1/json) | MIT-0 | `c1453022f490d2459a11819d83ad1d586e9ff65a12ac3e705ffebd46d3685dcf` |
| [click-8.5.1-py3-none-any.whl](https://pypi.org/pypi/click/8.5.1/json) | BSD-3-Clause | `8bb5376d2006950386f8c6427613334a2acadc5f559cb80e638d00b4df957e37` |
| [cryptography-51.0.1-cp311-abi3-manylinux_2_34_x86_64.whl](https://pypi.org/pypi/cryptography/51.0.1/json) | Apache-2.0 OR BSD-3-Clause | `17805e0fa1d90997b0841d4091e7f96b333af9ad5807f6dfee3ea2e630f5ed54` |
| [h11-0.16.0-py3-none-any.whl](https://pypi.org/pypi/h11/0.16.0/json) | MIT | `63cf8bbe7522de3bf65932fda1d9c2772064ffb3dae62d55932da54b31cb6c86` |
| [httpcore-1.0.9-py3-none-any.whl](https://pypi.org/pypi/httpcore/1.0.9/json) | BSD-3-Clause | `2d400746a40668fc9dec9810239072b40b4484b640a8c38fd654a024c7a1bf55` |
| [httpx-0.29.0-py3-none-any.whl](https://pypi.org/pypi/httpx/0.29.0/json) | BSD-3-Clause | `6734dcf742ced6e8018e45d3f9f7728975b6b3e1085a24f3e2c056069d858bd1` |
| [httpx_sse-0.4.3-py3-none-any.whl](https://pypi.org/pypi/httpx_sse/0.4.3/json) | MIT | `0ac1c9fe3c0afad2e0ebb25a934a59f4c7823b60792691f779fad2c5568830fc` |
| [idna-3.22-py3-none-any.whl](https://pypi.org/pypi/idna/3.22/json) | BSD-3-Clause | `31a31af1332d71003834bba75d6ace36b5c68932a27e803d745d3fb0e78988e4` |
| [jsonschema-4.26.0-py3-none-any.whl](https://pypi.org/pypi/jsonschema/4.26.0/json) | MIT | `d489f15263b8d200f8387e64b4c3a75f06629559fb73deb8fdfb525f2dab50ce` |
| [jsonschema_specifications-2025.9.1-py3-none-any.whl](https://pypi.org/pypi/jsonschema_specifications/2025.9.1/json) | MIT | `98802fee3a11ee76ecaca44429fda8a41bff98b00a0f2838151b113f210cc6fe` |
| [mcp-1.30.0-py3-none-any.whl](https://pypi.org/pypi/mcp/1.30.0/json) | MIT | `666edb5009503e1047c9d60346a756f94b261f05cc2625f23d41c728ffc484d0` |
| [pip-25.3-py3-none-any.whl](https://pypi.org/pypi/pip/25.3/json) | MIT | `9655943313a94722b7774661c21049070f6bbb0a1516bf02f7c8d5d9201514cd` |
| [pycparser-3.12-py3-none-any.whl](https://pypi.org/pypi/pycparser/3.12/json) | BSD-3-Clause | `a076f3f489b39b43ed13563a1dafe42447445bec2e294154ec5c57fcdda4c85e` |
| [pydantic-2.14.4-py3-none-any.whl](https://pypi.org/pypi/pydantic/2.14.4/json) | MIT | `653a2ad9f6d8858529c77c72717d0ea991d6c6837fe683246b2f4b2bbfc3fadc` |
| [pydantic_core-2.50.5-cp312-cp312-manylinux2014_x86_64.manylinux_2_17_x86_64.whl](https://pypi.org/pypi/pydantic_core/2.50.5/json) | MIT | `470bbc2495367f60d3ca849a8039e4c164701d10637e7743f4427d92651bdb6d` |
| [pydantic_settings-2.16.4-py3-none-any.whl](https://pypi.org/pypi/pydantic_settings/2.16.4/json) | MIT | `4847e7bee4579e8cc3c74beb22e462807270811e6aaadb4d07271a481e9daa75` |
| [pyjwt-2.15.1-py3-none-any.whl](https://pypi.org/pypi/pyjwt/2.15.1/json) | MIT | `42d59d631f7768a1028a64c7ff581a9bf7519804daf91fc5b6c56e30eec5e193` |
| [python_dotenv-1.2.5-py3-none-any.whl](https://pypi.org/pypi/python_dotenv/1.2.5/json) | BSD-3-Clause | `073c49d7fb901a4825ab4a42bb8c4b18e1a13b7b920344888a6f40dc1f9ae300` |
| [python_multipart-0.0.37-py3-none-any.whl](https://pypi.org/pypi/python_multipart/0.0.37/json) | Apache-2.0 | `d5b93904aa435d764f9fe8136daf870671aeaba51655be8c1112131bfe8369cd` |
| [referencing-0.37.0-py3-none-any.whl](https://pypi.org/pypi/referencing/0.37.0/json) | MIT | `381329a9f99628c9069361716891d34ad94af76e461dcb0335825aecc7692231` |
| [rpds_py-2026.12.2-cp312-cp312-manylinux2014_x86_64.manylinux_2_17_x86_64.whl](https://pypi.org/pypi/rpds_py/2026.12.2/json) | MIT | `766949b55603920e450a9f38025af80cedd35d0af0237162067d929efa82aa9f` |
| [sse_starlette-5.0.0-py3-none-any.whl](https://pypi.org/pypi/sse_starlette/5.0.0/json) | BSD-3-Clause | `b661fdea3bca44a2f5e3c0bfdcdab74437ae2562351e65dd14322acbe27608fd` |
| [starlette-1.11.2-py3-none-any.whl](https://pypi.org/pypi/starlette/1.11.2/json) | BSD-3-Clause | `90b90d0111f9dee1411d613b4a57efb31e6cd8c3f506efddd5f7b15dd32e1aa1` |
| [typing_extensions-4.16.0-py3-none-any.whl](https://pypi.org/pypi/typing_extensions/4.16.0/json) | PSF-2.0 | `481caa481374e813c1b176ada14e97f1f67a4539ce9cfeb3f350d78d6370c2e8` |
| [typing_inspection-0.4.5-py3-none-any.whl](https://pypi.org/pypi/typing_inspection/0.4.5/json) | MIT | `bc210535442b39e1bf2805e0c7a17dfd6a4ace760c84c7f7d16245d23a6b1c39` |
| [uvicorn-0.58.0-py3-none-any.whl](https://pypi.org/pypi/uvicorn/0.58.0/json) | BSD-3-Clause | `438461e63406d4d7688c70cfe5b83ac9bbb3dae0554e653fe4d154c64665603e` |
