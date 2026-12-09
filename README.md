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
  <a href="https://github.com/ottoKae/ERA5-GRiTS/releases"><img src="https://img.shields.io/badge/version-0.1.0b1-orange" alt="版本 0.1.0b1"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="MIT 许可证"></a>
  <a href="https://github.com/ottoKae/ERA5-GRiTS/actions"><img src="https://img.shields.io/badge/CI-Windows%20%7C%20Linux%20tested-blue" alt="Windows 和 Linux 已通过 CI"></a>
  <img src="https://img.shields.io/badge/macOS-not%20verified-lightgrey" alt="macOS 尚未单独验证">
</p>

**[English](README_EN.md) · 简体中文**

**ERA5-GRiTS 是基于 [ResearchDataHub（RDH）](https://github.com/Neiyako/ResearchDataHub) 数据获取能力构建的 ERA5 专用科研数据管线。核心成果是可验证、可恢复、可直接分析的区域 Data Cube 工作流。**

感谢 ResearchDataHub 的作者与贡献者提供 NCAR 数据发现和 HTTP 传输能力。本项目在运行时直接调用 RDH，并在此基础上实现 ERA5 专用科学处理、产品复用与本地分析接口。完整依赖归属与许可证见 [第三方致谢](THIRD_PARTY_NOTICES.md)。

通过 [NSF NCAR GDEX](https://gdex.ucar.edu/datasets/d633000/) 公开访问路线免费获取 ERA5 0.25° 逐小时数据，**无需 CDS 账号或 API Key**，按指定经纬度框生成本地 **Zarr Cube、Parquet 目录与来源记录**，支持成果复用、限流自动冷却和离线提取。当前为 **`0.1.0b1`（Beta）**，支持范围见下文。

## 快速开始

### 1. 安装

需要 **Python 3.12+、Git**，以及首次安装时访问 GitHub 和 Python 包源的网络连接。先克隆仓库并进入目录：

```sh
git clone https://github.com/ottoKae/ERA5-GRiTS.git
cd ERA5-GRiTS
```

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

`spatial` 安装矢量边界处理所需依赖。本仓库可以单独克隆、安装和运行，**RDH 是必需的运行时依赖**；pip 会按 [`pyproject.toml`](pyproject.toml) 自动安装固定提交 `0ac6532dc2de606566ab1a9980b2aee462c8b809`。无需手工维护另一份 RDH 源码，也无需启动 RDH 的 Web 应用、后台服务或 CLI。固定提交用于保持已验证的接口与行为，不会自动跟随上游最新版本。

常用自检命令：

```sh
era5grits doctor --config config/surface.example.yaml
era5grits variables
```

`doctor` 检查已安装依赖与配置，不下载数据；`variables` 列出当前配置支持的变量，不代表所有变量均已完成真实数据验收。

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

### 3. 下载与查看进度

先生成并检查计划，再启动低频自动下载：

```sh
era5grits plan --config config/my_surface.yaml
era5grits download --config config/my_surface.yaml
```

可在另一个终端查看进度（只读本地记录，不联网）：

```sh
era5grits status --config config/my_surface.yaml
```

**`download` 仅支持 `download_route: ncss`、`workers: 1`。默认行为：**

- 每次成功的源资产处理后至少等待 60 秒。
- 遇 HTTP 429 保存状态，默认按至少 2、4、8 小时自动冷却后恢复，最多自动恢复 3 次；服务端 `Retry-After` 更长时服从服务端。再次限流会保存新的冷却截止时间并退出。
- 重跑同一命令会复用已完成产品和校验通过的源文件。已有共享冷却在重启后仍有效；自动暂停计数在新命令中重新开始。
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

默认要求时间完整覆盖；如需检查部分覆盖的数据，可传入 `allow_partial=True`。读取已有 Cube 不需要访问 NCAR。

还提供 `create_boundary_mask()` 矢量边界掩膜和 `extract_stations_csv()` 站点提取。站点 CSV 输入须含 `station_id,longitude,latitude` 三列，经纬度使用 WGS84。详细示例见 [空间访问指南](docs/SPATIAL_ACCESS_ZH.md)；边界文件的来源、版本、CRS 与许可应由使用者核实。

## 下载路线：NCAR、S3 与 AWS 区域

ERA5 由 ECMWF 生产，NSF NCAR GDEX 整理发布本项目使用的产品。YAML 的 `download_route` 可选择以下入口：

| 配置值 | 读取与裁剪方式 | 使用命令 |
| --- | --- | --- |
| `ncss`（默认） | NCAR 服务端按区域、时间和变量返回子集，节省传输量，受服务可用性和限流影响 | `plan` + `download`；也支持 `process` |
| `gdex` | 下载 NCAR 完整全球原件，在本地裁剪 | `plan` + `process` |
| `osdf` | 经 OSDF 访问 NCAR 完整全球原件，在本地裁剪 | `plan` + `process` |
| `s3` | 从公开桶 `s3://nsf-ncar-era5` 下载完整全球原件，在本地裁剪 | `plan` + `process` |

整文件路线适合按需补缺；区域很小也仍需传输对应全球原件，应先检查计划中的文件大小。修改配置后使用：

```sh
era5grits plan --config config/my_surface.yaml
era5grits process --config config/my_surface.yaml --max-attempts 1 --stop-on-rate-limit --stop-on-failure
```

`process` 遇限流后保存状态并退出，不提供 `download` 的外层自动等待循环。整文件断点续传需源服务支持且能验证对象身份。当前 `lsp` 累计预报产品要求整文件路线，不能使用 NCSS。

**`s3://nsf-ncar-era5` 是 NCAR 同一公开数据集的分发位置；AWS `us-west-2` 是其存储区域，不是另一套 ERA5 数据源。** 本机直读 S3 与在同区云主机读取的区别是计算位置和传输路径。本项目当前在本地裁剪，不创建 EC2、EBS 或其他付费云资源，也不自动执行云端裁剪。见 [AWS 数据登记](https://registry.opendata.aws/nsf-ncar-era5/)。

不同入口不能仅凭数据集名称认定文件字节相同：原件需核对对象版本与 SHA-256；NCSS 返回服务端生成的子集，应比较解码后的坐标、时间、层位、单位、缺测和数值。

## 当前状态与支持范围

当前版本为 **`0.1.0b1`（Beta）**，发布文件见 [GitHub Releases](https://github.com/ottoKae/ERA5-GRiTS/releases)。

| 能力 | 验收范围与限制 |
| --- | --- |
| 地表、压力、柱积分和静态场 | 已有代表性 ERA5 样本完成生产与数值检查，不表示所有变量、年月均已验收。 |
| 预报类 | `lsp` 有代表性样本；其他预报变量及均值、极值语义尚未完成验收。 |
| Cube 读取、只读状态与站点 CSV | 已在真实本地归档上完成检查。 |
| 矢量边界掩膜 | 已验收合成几何及公开 geoBoundaries 河南样本的投影 GPKG、UTF-8 Shapefile 与 CRS 转换；样本不代表权威行政区划。 |
| 平台与安装 | Windows 与 Ubuntu Linux 的 Python 3.12 各通过 153 项离线测试，并完成打包与安装检查；见 [双平台 CI](https://github.com/ottoKae/ERA5-GRiTS/actions/runs/48234714693)。macOS 尚未纳入 CI 或单独验收。 |
| 覆盖与数据源 | 九年全量及完整 224 条目尚未完成；当前工作流使用 NCAR 公开源，CDS 尚未接入。 |

软件提供区域格点选择、来源与数值校验、可验证的缓存复用、限流暂停及离线提取。公共服务的限流和公网波动仍会影响下载；HTTP 429 不能据此推定固定的单用户配额或限流窗口。运行期会监测磁盘剩余空间，并在低于预留阈值时请求停止任务。

## 本地测试

开发与测试需要安装 `dev` 依赖。为每次测试选择专用临时目录，pytest 会清理该目录：

```sh
python -m pip install -e ".[dev,spatial]"
python -m pytest -p no:cacheprovider --basetemp .tmp/tests/era5grits/run1
```

测试使用合成数据和本地 HTTP fixture，不下载 ERA5，不代表公共服务长期可用。不要提交私有配置、凭据、下载产物或运行日志。

## 许可证与数据引用

- **代码许可**：[MIT License](LICENSE)。RDH 的版权与许可声明保留在 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
- **数据引用**：ERA5 数据由 ECMWF/Copernicus 提供并经 NSF NCAR GDEX 发布，数据集 DOI 为 [10.5065/BH6N-5N20](https://doi.org/10.5065/BH6N-5N20)，GDEX 页面标明 CC BY 4.0。科研成果应按数据提供方要求引用和致谢；软件许可证不替代数据引用义务，详见 [第三方致谢与数据引用](THIRD_PARTY_NOTICES.md)。
