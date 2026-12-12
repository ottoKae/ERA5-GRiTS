# ERA5-GRiTS 省界掩膜与站点提取

在仓库根目录安装空间依赖。

```sh
python -m pip install -e ".[spatial]"
```

以下两个示例可分别运行。请先按 [README](../README.md) 完成默认[地表示例](../config/surface.example.yaml)的下载。示例从仓库根目录读取 `outputs/surface-pilot` 中 2024 年 1 月 1 日 00 至 05 UTC 的六个 `t2m` 时次。

## 省界掩膜

`create_boundary_mask()` 按 Cube 的格点中心生成二维 `inside_region` 布尔数组，边界上的格点计入。输入可含孔洞或 MultiPolygon。WGS84 GeoJSON 可直接读取，其他坐标系由 GeoPandas/PROJ 转换到 WGS84。

请另备许可允许使用、覆盖研究区且带有正确 CRS 的面边界文件。将下方文件名、来源、版本和许可替换为实际信息。多要素文件须按实际字段名和属性值设置 `feature_properties`，单要素文件可省略该参数。投影 Shapefile/GPKG 需要可用的 PROJ/GDAL 数据文件。掩膜属性记录边界来源、版本、许可、原始文件集 SHA-256、格网标识与全球行列。

```python
from era5grits import open_cube
from era5grits.spatial import create_boundary_mask

root = "outputs/surface-pilot"
with open_cube(root, ("t2m",), start="2024-01-01T00:00:00Z", end="2024-01-01T06:00:00Z") as cube:
    mask = create_boundary_mask(
        cube,
        "province-boundary.gpkg",
        source="经核实的数据提供方",
        version="数据版本",
        license="许可名称",
        feature_properties={"province": "Example Province"},
    )
    mask.to_zarr("province-mask.zarr", mode="w", consolidated=False)
```

测试除合成几何外，还使用公开 geoBoundaries CHN ADM1 中的河南要素，临时生成 EPSG:3857 GeoPackage 与 UTF-8 Shapefile，并核对中文属性选择、坐标转换和格点掩膜。该公开边界的源年份为 2019，底图来源为 Wikimedia Commons；它用于软件集成测试，不代表权威或适合某项研究的法定边界。来源、版本、许可和文件处理记录见[测试夹具说明](../tests/fixtures/README.md)。实际研究请自行确认边界来源及其适用性，并在目标 Cube 上完成独立格点核对。

## 站点 CSV 提取

将以下示例保存为仓库根目录的 `stations.csv`。站点坐标使用 WGS84，须落在 Cube 坐标范围内。提取时按 Haversine 球面距离选择最近格点。距离相同时，按全球行、全球列升序决定。不同站点可以对应同一格点。

```csv
station_id,longitude,latitude
example,114.25,30.25
```

```python
from era5grits import open_cube
from era5grits.spatial import extract_stations_csv

root = "outputs/surface-pilot"
with open_cube(root, ("t2m",), start="2024-01-01T00:00:00Z", end="2024-01-01T06:00:00Z") as cube:
    result = extract_stations_csv(
        cube,
        "stations.csv",
        "station-values.csv",
        variables=("t2m",),
    )
    print(result)
```

本例输出六行数据。提取多个变量时，请在两处变量列表中同时添加变量，并确保它们在同一归档内、格网兼容且覆盖所选时段。拼接同一变量的多个产品时，单位冲突会报错，不自动换算。静态 `lsm` 可作为二维场读取，没有时间维，不能导出为逐小时站点观测。

输出为长表，包含站号、输入与格点坐标、全球行列、距离、UTC 时次、变量、单位、压力层和值。压力层逐层输出，缺测值留空。旁侧 `.metadata.json` 记录输入哈希、来源 unit ID 和 Cube 时间覆盖。处理按 168 小时数据块读取，显式允许部分时间覆盖时，缺口会记录在元数据中。

站点提取不会自动应用省界掩膜，也不会修改原 Cube。若只处理省内站点，应先用来源适合该研究且经过验收的边界掩膜筛选站点。
