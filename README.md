<p align="center">
  <img src="assets/logo.svg" width="224" height="189" alt="ERA5-GRiTS：ERA5 经纬网格与逐小时风场流线">
</p>

<p align="center">
  <em>把 ERA5 逐小时数据整理为可复用的区域格网时间序列。</em>
  <br>
  <em>免费访问 NCAR ERA5 · 区域裁剪与校验 · 本地 Zarr Cube 与站点提取</em>
</p>

<p align="center">
  <a href="#快速开始"><img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&amp;logoColor=white" alt="Python 3.12 及以上"></a>
  <a href="#当前状态与支持范围"><img src="https://img.shields.io/badge/version-1.0.2-blue" alt="版本 1.0.2"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-GRiTS%20NC%201.0-226476" alt="GRiTS 非商业软件许可 1.0"></a>
  <a href="https://github.com/ottoKae/ERA5-GRiTS/actions"><img src="https://img.shields.io/badge/CI-Windows%20%7C%20Linux-blue" alt="Windows 和 Linux 双平台 CI"></a>
  <a href="https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48927605737"><img src="https://img.shields.io/badge/macOS-15.8.3%20arm64-blue" alt="已单独验证 macOS 15.8.3 arm64、Python 3.12.10"></a>
</p>

**[English](README_EN.md) · 简体中文 · [GRiTS Agent](https://github.com/ottoKae/GRiTS_Data_Cubes_Agent/blob/main/README.zh-CN.md)**

**ERA5-GRiTS 是基于 [ResearchDataHub（RDH）](https://github.com/Neiyako/ResearchDataHub) 数据获取能力构建的 ERA5 专用科研数据管线。核心成果是可验证、可恢复、可直接分析的区域 Data Cube 工作流。**

感谢 ResearchDataHub 的作者与贡献者提供 NCAR 数据发现和 HTTP 传输能力。本项目在运行时直接调用 RDH，并在此基础上实现 ERA5 专用科学处理、产品复用与本地分析接口。完整依赖归属与许可证见 [第三方致谢](THIRD_PARTY_NOTICES.md)。

通过 [NSF NCAR GDEX](https://gdex.ucar.edu/datasets/d633000/) 公开访问路线免费获取 ERA5 0.25° 逐小时数据，**无需 CDS 账号或 API Key**，按指定经纬度框生成本地 **Zarr Cube、Parquet 目录与来源记录**，支持成果复用、限流自动冷却和离线提取。本页对应 **`1.0.2`**，见[支持范围](#当前状态与支持范围)。

## 快速开始

### 1. 安装

需要 **Python 3.12+、Git**，以及首次安装时访问 GitHub 和 Python 包源的网络连接。已有源码或已解压源码包时，进入包含 `pyproject.toml` 的目录即可。也可以获取当前主分支源码。

```sh
git clone --branch main https://github.com/ottoKae/ERA5-GRiTS.git
cd ERA5-GRiTS
```

使用 wheel 时，在下方激活虚拟环境后，将源码安装命令换成 `python -m pip install "./era5grits-1.0.2-py3-none-any.whl[spatial]"`，按实际位置调整文件路径。`spatial` 提供矢量掩膜依赖。wheel 用户还需将[地表示例](config/surface.example.yaml)和[气压层示例](config/pressure.example.yaml)保存到工作目录的 `config/` 下。

<details open>
<summary>Windows · PowerShell</summary>

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[spatial]"
era5grits --help
```

</details>

<details>
<summary>Linux / macOS · Bash 或 Zsh</summary>

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[spatial]"
era5grits --help
```

</details>

本仓库可以单独克隆、安装和运行。**RDH 是必需的运行时依赖**。pip 会按 [`pyproject.toml`](pyproject.toml) 自动安装固定提交 `0ac6532dc2de606566ab1a9980b2aee462c8b809`。无需手工维护另一份 RDH 源码，也无需启动 RDH 的 Web 应用、后台服务或 CLI。固定提交用于保持已验证的接口与行为，不会自动跟随上游最新版本。

常用自检命令：

```sh
era5grits doctor --config config/surface.example.yaml
era5grits variables
```

`doctor` 显示已安装依赖的版本并解析配置，过程不下载数据。`variables` 列出所有已配置的变量映射，实测范围见[当前状态与支持范围](#当前状态与支持范围)。

### 2. 准备配置文件

复制地表示例配置：

```powershell
# Windows PowerShell
Copy-Item config/surface.example.yaml config/my_surface.yaml
```

```sh
# Linux / macOS
cp config/surface.example.yaml config/my_surface.yaml
```

按需修改 `output_root`、`variables`、`start` / `end` 和 `bbox`：

- 时间区间为左闭右开 UTC，起止时间必须为整点。
- `bbox` 顺序为 `[西, 南, 东, 北]`，单位为十进制度。
- 相对 `output_root` 按 YAML 所在目录解析。示例的 `../outputs/surface-pilot` 指向仓库下的 `outputs/surface-pilot`。
- 示例默认使用 `download_route: ncss` 和 `workers: 1`，请求 2024-01-01 的前六个小时。

气压层配置见 [`config/pressure.example.yaml`](config/pressure.example.yaml)，示例选择 1000、850、500 hPa 三层；可按需选择支持的压力层。

**从六小时扩到整月**　以示例中的小区域为例，保留起点，将 `end` 改为 `'2024-02-01T00:00:00Z'`，同时按产品修改 `segment_hours`。

| 2024 年 1 月 | `segment_hours` | 每变量请求段数 | 空缓存预留量 |
| --- | ---: | ---: | ---: |
| 地表 | 744 | 1 | 64 MiB |
| 气压层 | 24 | 31 | 1,984 MiB |

NCSS 按单变量、单月预留缓存。若仍用 6 小时分段，空缓存需要 124 × 64 = 7,936 MiB，超过默认 `raw_cache_mb: 4096`，会在传输前停止。表中按每段上限 `max_response_mb: 64` 计算。扩大区域时还需确认单次响应能装下，气压层按源文件返回的全部层估算。只想试用时保留六小时配置即可。

### 3. 下载与查看进度

先生成并检查计划，再启动低频自动下载：

```sh
era5grits plan --config config/my_surface.yaml
era5grits download --config config/my_surface.yaml
```

在另一个终端进入相同工作目录并激活虚拟环境，即可离线查看进度。

```sh
era5grits status --config config/my_surface.yaml
```

有计划时，`counts` 和 `units` 显示完成数和各产品状态。`latest_run` 和 `process_report` 记录最近一次运行及停止原因。`status` 为 `complete` 表示该计划的产品均已登记且收据匹配。状态查询不判断进程是否仍在运行，也不重算数据块哈希。

若 `cooldown.active` 为真，请查看最早重试时间 `cooldown.not_before_utc`。同一 `output_root` 下各路线共享冷却记录，重启后仍有效。`download` 会自动等待。切换到整文件路线时请等冷却到期再执行 `process`，以免等待期间触发 30 分钟无进展限制。

**`download` 仅支持 `download_route: ncss`、`workers: 1`。默认行为：**

- 每次成功的源资产处理后至少等待 60 秒。
- 遇 HTTP 429 保存状态，默认按至少 2、4、8 小时自动冷却后恢复，最多自动恢复 3 次；服务端 `Retry-After` 更长时服从服务端。再次限流会保存新的冷却截止时间并退出。
- 重跑同一命令会复用已完成产品和校验通过的源文件。新命令重新计算自动暂停次数。
- NCSS 动态子集未完成的响应通常需要重新请求；这里的恢复任务与成果复用不表示 NCSS 支持字节级断点续传。

可显式调整间隔和暂停次数：

```sh
era5grits download --config config/my_surface.yaml --success-interval-seconds 60 --rate-limit-cooldown-seconds 7200 --max-rate-limit-pauses 3
```

同一 `output_root` 只运行一个下载进程。电脑须保持运行、网络可用；关闭终端或电脑休眠不会继续下载，此命令不是系统后台服务。按 `Ctrl+C` 可中断，之后用相同配置恢复。

其他错误以及磁盘、内存和传输预算限制仍会停止任务并报告原因；当前每批默认 6 小时、2 GiB 传输载荷等限制保留，自动冷却等待不计入该批运行时间。低频设置是客户端运行策略，不是已测得的 NCAR 配额，不承诺固定速度或隔夜完成。

## 读取数据与空间提取

下载完成后，可离线读取本地 Cube。下面的时间与变量对应未修改的地表示例；在仓库根目录运行，若调整了配置，应同步修改 `root`、变量和时间：

```python
from era5grits import open_cube

root = "outputs/surface-pilot"
with open_cube(
    root,
    variables=("t2m", "u10"),
    start="2024-01-01T00:00:00Z",
    end="2024-01-01T06:00:00Z",
) as cube:
    print(cube)
```

默认要求逐小时完整覆盖。若每个时变变量在请求时段内都有数据，可用 `allow_partial=True` 将缺失时次补为 NaN，并查看 `cube.attrs["coverage"]` 中的缺口记录。同一变量有重叠产品时，用 `unit_ids` 明确选择。读取已有 Cube 不需要访问 NCAR。

`coverage` 按时间坐标统计。缺少 Zarr 数据块时，时间轴仍可能完整，读取值却为 NaN。归档交接时应按 `products/<unit_id>.json` 中的文件清单核对大小和 SHA-256。处理流程复用成品前会执行此检查。

还提供 `create_boundary_mask()` 矢量边界掩膜和 `extract_stations_csv()` 站点提取。站点 CSV 输入须含 `station_id,longitude,latitude` 三列，经纬度使用 WGS84。站点输出只支持时变变量，二维静态场 `lsm` 可直接在 Cube 中读取。详细示例见[空间访问指南](docs/SPATIAL_ACCESS_ZH.md)。请核实边界文件的来源、版本、CRS 和许可。

## 下载路线：NCAR、S3 与 AWS 区域

ERA5 由 ECMWF 生产，NSF NCAR GDEX 整理发布本项目使用的产品。YAML 的 `download_route` 可选择以下入口：

| 配置值 | 读取与裁剪方式 | 使用命令 |
| --- | --- | --- |
| `ncss`（默认） | NCAR 服务端按区域、时间和变量返回子集，节省传输量，受服务可用性和限流影响 | `plan` + `download`；也支持 `process` |
| `gdex` | 下载 NCAR 完整全球原件，在本地裁剪 | `plan` + `process` |
| `osdf` | 经 OSDF 访问 NCAR 完整全球原件，在本地裁剪 | `plan` + `process` |
| `s3` | 从公开桶 `s3://nsf-ncar-era5` 下载完整全球原件，在本地裁剪 | `plan` + `process` |

整文件路线即使只取小区域也会传输全球原件。将 `download_route` 改为 `gdex`、`osdf` 或 `s3`，保留 `workers: 1`。先运行 `plan`，检查输出路径指向的计划及其月度清单中的文件大小，再运行 `process`。

```sh
era5grits plan --config config/my_surface.yaml
era5grits process --config config/my_surface.yaml --max-attempts 1
```

这里的 `--max-attempts 1` 限制每个源文件的调度尝试次数。单个文件失败后，程序可能继续处理其他文件，请用 `status` 查看缺口。整文件路线不支持 NCSS 专用的 `--stop-on-rate-limit` 和 `--stop-on-failure`，也没有 `download` 的自动等待恢复循环。字节续传要求源服务支持且能验证对象身份。

S3 启用 `stream_bulk: true` 时，若传输量刚好达到预算，完整原件和收据可能已保存，但裁剪尚未开始。保留它们并用原配置重新运行 `process`，程序会校验并复用匹配的原件。用 `status` 确认区域产品是否已完成。

**`s3://nsf-ncar-era5` 是 NCAR 同一公开数据集的分发位置。AWS `us-west-2` 是其存储区域。** 本机直读 S3 与在同区云主机读取的区别是计算位置和传输路径。本项目当前在本地裁剪，不创建 EC2、EBS 或其他付费云资源，也不自动执行云端裁剪。见 [AWS 数据登记](https://registry.opendata.aws/nsf-ncar-era5/)。

不同入口不能仅凭数据集名称认定文件字节相同：原件需核对对象版本与 SHA-256；NCSS 返回服务端生成的子集，应比较解码后的坐标、时间、层位、单位、缺测和数值。

## 当前状态与支持范围

**`1.0.2` 的稳定支持范围**包括下表已验收的八个变量。已发布的版本与附件见 [GitHub Releases](https://github.com/ottoKae/ERA5-GRiTS/releases)。

**1.0.1 修复**　`lsp` 跨文件交接时，每个有效时次只分配给一个文件。程序在下载前检查旧预报计划中越界、重叠或缺失的时段。有效计划和单元 ID 保持不变。

| 能力 | 验收范围与限制 |
| --- | --- |
| 地表与气压层分析场 | NCSS 实样已验收逐小时地表 `t2m, d2m, u10, v10` 和气压层 `t, q`。气压层按实际返回的坐标以 hPa 选择，已验收 37 层样本。 |
| 柱积分与静态场 | NCSS 实样已验收逐小时 `viwve` 和二维静态 `lsm`。读取静态场时保留原始分数值。 |
| 其他分析变量 | `sp, msl, u, v, z, r, clwc, ciwc` 已有映射，仍按变量和时段逐项验收，未纳入八项稳定支持范围。 |
| 预报类（实验性） | `lsp` 仅走整文件路线。真实 S3 样本仅逐值核对了截至 2017-01-01 00 UTC 的一小时累计量。`v1.0.0` 的跨文件计划可能重复分配时次，见下方恢复说明。总降水 `tp`、均值、极值和预报瞬时量均未验收。 |
| Cube 读取、只读状态与站点 CSV | 已在真实本地归档上完成检查。 |
| 矢量边界掩膜 | 已验收合成几何及公开 geoBoundaries 河南样本的投影 GPKG、UTF-8 Shapefile 与 CRS 转换；样本不代表权威行政区划。 |
| Windows 与 Linux | Windows 和 Ubuntu Linux（Python 3.12）在 [LSP 修复的双平台 CI](https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48928324402) 各通过 178 项离线测试及打包安装检查。[查看各提交的 CI 结果](https://github.com/ottoKae/ERA5-GRiTS/actions/workflows/tests.yml)。 |
| macOS | 1.0.0 在 [macOS 15.8.3、Apple Silicon（arm64）、Python 3.12.10](https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48927605737) 单独通过 162 项离线测试，已发布的 wheel 另通过 5 项空间测试。尚未在 macOS 上验证 1.0.1，也未验证 Intel Mac，常规 CI 仍仅运行 Windows 和 Ubuntu。 |
| 覆盖与数据源 | 九年全量及完整 224 条目尚未完成；当前工作流使用 NCAR 公开源，CDS 尚未接入。 |

软件提供区域格点选择、来源与数值校验、可验证的缓存复用、限流暂停及离线提取。公共服务的限流和公网波动仍会影响下载；HTTP 429 不能据此推定固定的单用户配额或限流窗口。运行期会监测磁盘剩余空间，并在低于预留阈值时请求停止任务。

### 恢复旧版 LSP 计划

交接日的 06 UTC 属于前一文件，07 UTC 起属于后一文件。使用 `v1.0.0` 生成过 `lsp` 计划的用户，请先按上方安装步骤升级到 `v1.0.1` 或更高版本，再用原配置执行 `plan`。整日交接和中断恢复已用两个合成文件验证，真实双文件逐值验收仍待完成，暂勿用于整日或整月生产。

若 `plan` 或 `process` 报告旧计划越界、重叠或缺时，请保留原计划和成品。等待原目录的冷却到期，复制配置，将 `output_root` 指向新的空目录，再运行 `era5grits plan --config config/lsp_retry.yaml`（替换为新配置路径）。核对每月文件、时段和下载量后，按需运行 `process`。有效旧计划和已完成的单小时产品可继续在原目录复用。

## 本地测试

开发与测试需要安装 `dev` 依赖。先创建临时目录的父目录，每次运行使用独立的 `--basetemp`，pytest 会清理该目录。

```sh
python -m pip install -e ".[dev,spatial]"
python -c "from pathlib import Path; Path('.tmp/tests/era5grits').mkdir(parents=True, exist_ok=True)"
python -m pytest -p no:cacheprovider --basetemp .tmp/tests/era5grits/run1
```

测试使用合成数据和本地 HTTP fixture，不下载 ERA5，不代表公共服务长期可用。不要提交私有配置、凭据、下载产物或运行日志。

## 许可证与数据引用

**[GRiTS 非商业软件许可 1.0](LICENSE)**　自有代码从本版（`1.0.2`）起免费用于非商业科研、教学和个人项目。**禁止商用及有偿交付**，包括高校承接的有偿委托项目、企业内部商业运营和收费 API。旧版及第三方材料保留原有条款。

- RDH 的版权与许可声明保留在 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
- **数据引用**：ERA5 数据由 ECMWF/Copernicus 提供并经 NSF NCAR GDEX 发布，数据集 DOI 为 [10.5065/BH6N-5N20](https://doi.org/10.5065/BH6N-5N20)，GDEX 页面标明 CC BY 4.0。科研成果应按数据提供方要求引用和致谢；软件许可证不替代数据引用义务，详见 [第三方致谢与数据引用](THIRD_PARTY_NOTICES.md)。
