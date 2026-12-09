# ERA5-GRiTS 省界掩膜与站点提取

安装空间依赖：

```sh
python -m pip install -e ".[spatial]"
```

## 省界掩膜

`create_boundary_mask()` 读取带 CRS 的矢量边界，按 Cube 的真实格点中心生成二维 `inside_region` 布尔数组。边界上的格点计入；多要素文件需通过 `feature_properties` 指定目标要素。输入可含孔洞或 MultiPolygon。WGS84 GeoJSON 可直接读取；其他坐标系由 GeoPandas/PROJ 转换到 WGS84。

掩膜属性记录边界来源、版本、许可、原始文件集 SHA-256、格网标识与全球行列。调用者负责核实输入文件的来源和使用许可。运行投影 Shapefile/GPKG 时，环境需要可用的 PROJ/GDAL 数据文件；数据安装方式取决于所用 Python 发行版。

```python
from era5grits import open_cube
from era5grits.spatial import create_boundary_mask

with open_cube(root, ("t2m",), start="2025-12-01", end="2026-01-01") as cube:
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

输入 CSV 需要 `station_id,longitude,latitude` 三列，坐标为 WGS84。函数按 Haversine 球面距离选择 Cube 最近格点；距离相同时，以全球行、全球列升序决定。站点需落在 Cube 坐标范围内，不同站点可以对应同一格点。

```python
from era5grits import open_cube
from era5grits.spatial import extract_stations_csv

with open_cube(root, ("t2m", "t", "q"), start="2025-12-01", end="2026-01-01") as cube:
    result = extract_stations_csv(
        cube,
        "stations.csv",
        "station-values.csv",
        variables=("t2m", "t", "q"),
    )
    print(result)
```

输出为长表，包含站号、输入与格点坐标、全球行列、距离、UTC 时次、变量、单位、压力层和值。压力层逐层输出，缺测值留空。旁侧 `.metadata.json` 记录输入哈希、来源 unit ID 和 Cube 时间覆盖。处理按 168 小时数据块读取；显式允许部分时间覆盖时，缺口会记录在元数据中。

站点提取不会自动应用省界掩膜，也不会修改原 Cube。若只处理省内站点，应先用来源适合该研究且经过验收的边界掩膜筛选站点。
