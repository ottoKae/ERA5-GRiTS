# Boundary fixture attribution

`henan_geoboundaries_china_adm1_2019.geojson` contains the Henan Province feature extracted without geometry changes from the China ADM1 layer in geoBoundaries snapshot `1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc`.

- Metadata: [geoBoundaries CHN ADM1 API record](https://www.geoboundaries.org/api/current/gbOpen/CHN/ADM1/)
- Source layer: [snapshot GeoJSON](https://www.geoboundaries.org/data/snapshots/1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/gbOpen/CHN/ADM1/geoBoundaries-CHN-ADM1.geojson)
- Boundary ID: `CHN-ADM1-43563684`
- Boundary year: 2019; source data update: 2023-01-19; snapshot build: 2026-11-02
- Boundary-specific license: Public Domain, as reported in the API record
- Upstream source: geoBoundaries, Wikimedia Commons (`China_blank_province_map.svg`)
- Citation: Runfola et al. (2020), “geoBoundaries: A global database of political administrative boundaries,” *PLOS ONE* 15(4), e0231866, https://doi.org/10.1371/journal.pone.0231866.

The automated test projects this fixture to EPSG:3857, writes temporary GeoPackage and UTF-8 Shapefile inputs, and adds a Chinese-name property to exercise vector parsing, CRS conversion, and property matching. It is a software integration fixture, not a certification of an authoritative legal boundary.
