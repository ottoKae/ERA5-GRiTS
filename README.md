<p align="center">
  <img src="assets/logo.svg" width="224" height="189" alt="ERA5-GRiTS：ERA5 经纬网格与逐小时风场流线">
</p>

<p align="center">
  <em>把 ERA5 小时数据整理为可复用的区域格网时间序列。</em>
  <br>
  <em>从 NCAR 数据访问、科学变量校验到 Zarr Cube 与本地提取。</em>
</p>

<p align="center">
  <a href="#安装"><img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&amp;logoColor=white" alt="Python 3.12 及以上"></a>
  <a href="pyproject.toml"><img src="https://img.shields.io/badge/version-0.1.0b1%20candidate-orange" alt="版本候选 0.1.0b1"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="MIT 许可证"></a>
</p>

ERA5-GRiTS 读取 NSF NCAR GDEX 发布的 ERA5 0.25° 小时产品，按区域和变量生成 Zarr 数据、Parquet 目录与来源记录。它面向科研数据整理与复用；运行结果应结合数据来源、时间、区域、变量和本机验收记录解释。

## 当前版本与支持范围

当前源码准备作为 **`0.1.0b1` Beta 候选**。它不是九年全量数据交付，也不表示所有 224 个计划条目均已验收。Beta 发布门槛和正式版计划尚在执行。

| 能力 | 当前证据与限制 |
| --- | --- |
| 地表、压力、柱积分和静态场 | 代码链路已实现，已有代表性 ERA5 样本完成生产和数值检查；样本通过不等于所有年月均已下载。 |
| 核心六变量 `t2m, d2m, u10, v10, t, q` | 2017-01 的 `t2m/u10/v10` 已完成逐值验收；`d2m` 最近一次请求受到 NCSS HTTP 429 限流。边界月与后续压力月仍未全部通过。 |
| 预报类 | `lsp` 有代表性样本；均值、极值及其他预报变量仍属实验范围。 |
| `open_cube()` 与 `era5grits status` | 已在本机真实归档上完成检查；`status` 只读本地记录，不发起下载。 |
| 站点 CSV 提取 | 已用本机真实产品完成逐值检查。 |
| 矢量边界掩膜 | 合成几何及公开 geoBoundaries 河南样本的投影 GPKG／UTF-8 Shapefile、CRS 转换和中文属性读取均已验收；样本不是权威行政区划，也不默认适用于具体研究。 |
| 全量与平台 | 2017–2025 河南九年全量及完整 224 条目尚未完成；Windows 与 Ubuntu 24.04/WSL 的干净 Python 3.12 环境各通过 144 项离线测试，GitHub Actions 尚未运行。 |

## 数据来源与访问方式：NCAR、S3 与 AWS 区域

ERA5 由 ECMWF 生产，NSF NCAR GDEX 整理发布本项目使用的产品。`s3://nsf-ncar-era5` 是 NSF NCAR 同一公开数据集的一种 S3 分发位置，位于 AWS `us-west-2` 区域；**AWS 区域是数据存放位置，不是新的 ERA5 数据源**。[NCAR 数据集](https://gdex.ucar.edu/datasets/d633000/) · [AWS 数据登记](https://registry.opendata.aws/nsf-ncar-era5/) · [AWS 区域说明](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.RegionsAndAvailabilityZones.html)

不同路线返回的数据形态不同：

| 路线 | 读取内容 | 裁剪位置 | 回到本地的内容 |
| --- | --- | --- | --- |
| NCAR THREDDS NCSS | 按区域、时间和变量请求的子集 | NCAR 服务端 | 请求的 NetCDF 子集；受服务可用性和限流影响 |
| NCAR GDEX / OSDF | NCAR 发布的完整归档文件 | 本地 | 完整全球原件，之后由本地流程裁剪 |
| 本机读取 NCAR S3 | S3 桶中的完整归档对象 | 本地 | 完整全球原件；网络出口影响速度与稳定性 |
| 同区域云端读取 S3 | 同一桶中的归档对象 | 云主机本地 | 可只回传裁剪结果，但需创建和运行云资源 |

同区域 S3 读取改变的是**计算位置和传输路径**，不是数据集。若两个路线读取同一对象版本并且 SHA-256 一致，才可据此确认原始字节相同；NCSS 返回的是服务端生成的区域子集，文件哈希通常不同，应比较解码后的坐标、时间、层位、单位、缺测和数值。本项目当前不创建 EC2、EBS 或其他付费云资源；同区域云端裁剪不属于当前免费运行流程。

`ResearchDataHub` 为本项目提供 NCAR 发现与传输链路的固定版本；选择 S3 下载入口本身不会创建云主机，也不会自动执行云端裁剪。完整第三方致谢、软件许可证与 ERA5 数据引用要求见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。GDEX 数据集页面列出的 DOI 为 [10.5065/BH6N-5N20](https://doi.org/10.5065/BH6N-5N20)，并标明 CC BY 4.0；科研输出应按数据提供方要求引用和致谢。

## 安装

需要 Python 3.12 或更新版本，以及 Git（依赖 `ResearchDataHub` 固定 Git 提交）。

<details open>
<summary>Windows · PowerShell</summary>

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev,spatial]"
era5grits --help
```

</details>

<details>
<summary>Linux / macOS · Bash 或 Zsh</summary>

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[dev,spatial]"
era5grits --help
```

</details>

依赖首次安装需要网络。下载 ERA5 时还需要能够访问 NCAR；NCSS 可能返回 HTTP 429，程序会按运行控制保存暂停状态。检查本地配置与依赖可运行 `era5grits doctor --config config/surface.example.yaml`；列出已配置的变量可运行 `era5grits variables`。

## 准备配置与运行

将示例配置复制到自己的任务目录，修改区域、时间、变量和输出目录。时间区间为左闭右开 UTC；`bbox` 顺序为西、南、东、北，单位为十进制度。示例使用单并发和短时间窗口，正式任务应先核对目标 NCAR 资料集、变量和可用时段。

```powershell
Copy-Item config/surface.example.yaml config/my_surface.yaml
```

先生成并检查冻结计划，再开始下载：

```sh
era5grits plan --config config/my_surface.yaml
era5grits process --config config/my_surface.yaml --max-attempts 1 --stop-on-rate-limit --stop-on-failure
era5grits status --config config/my_surface.yaml
```

`process` 会访问配置指定的数据源；重复运行前先查看状态并遵守共享冷却时间。不要为绕过 429 同时启动多个相同输出根目录的进程。`status` 是本地只读命令，不联网、不创建计划。输出根目录由配置中的 `output_root` 指定；产品按不可变单元写入，目录和来源记录可用于之后离线读取。

压力层配置示例见 [`config/pressure.example.yaml`](config/pressure.example.yaml)。当前示例配置和能力列表不等于 224 条目均已通过真实数据验证。

## 读取 Cube 与空间提取

`open_cube()` 从本地产物目录和 catalog 读取一个或多个变量及指定时间段。缺失时间默认报错；明确允许部分覆盖时会返回带缺测状态的结果。

```python
from era5grits import open_cube

root = "outputs/surface-pilot"
with open_cube(
    root,
    variables=("t2m", "u10"),
    start="2024-01-01T00:00:00Z",
    end="2024-01-02T00:00:00Z",
) as cube:
    print(cube)
```

站点 CSV 输入需要 `station_id,longitude,latitude` 三列并使用 WGS84。掩膜和提取细节见[空间访问指南](docs/SPATIAL_ACCESS_ZH.md)。掩膜输入的来源、版本、坐标系与许可应由使用者核实。

## 本地测试

```sh
python -m pytest -p no:cacheprovider --basetemp .tmp/tests/era5grits/run1
```

测试使用合成数据和本地 HTTP fixture；它们不代表 NCAR/CDS/S3 服务长期可用，也不替代针对真实数据的科学验收。不要把私有配置、下载产物、运行日志或凭据提交到仓库。

## 许可证与引用

代码采用 MIT 许可证。ERA5 数据由 ECMWF/Copernicus 提供，经 NSF NCAR GDEX 发布；数据使用、引用和致谢要求与代码许可证分开，详见 [第三方致谢与数据引用](THIRD_PARTY_NOTICES.md)。
