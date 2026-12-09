# Third-party acknowledgements

ERA5-GRiTS explicitly uses the NCAR GDEX / THREDDS NetCDF Subset Service (NCSS)
download chain implemented by **[Neiyako/ResearchDataHub](https://github.com/Neiyako/ResearchDataHub)**.
We thank its author and contributors for implementing and documenting this route.

The dependency is pinned to commit
`0ac6532dc2de606566ab1a9980b2aee462c8b809` (package version 1.4.0).
ERA5-GRiTS directly imports and calls `researchdatahub.sources.ncar.NCARAdapter`
for catalogue discovery and NCSS asset construction, and
`researchdatahub.transfer.http.HttpTransportAdapter` for HTTP transfers.
This is actual runtime reuse, not only architectural inspiration. ERA5-GRiTS adds
an hourly NCSS endpoint correction, scientific selection/validation, monthly
Zarr cubes, a Parquet catalogue and provenance records. Its pressure selection
is performed locally after the upstream NCSS request returns all levels.
The upstream checkout is preserved without modifications.

ResearchDataHub is MIT licensed. Its copyright and permission notice follow:

```text
MIT License

Copyright (c) 2026 ResearchDataHub contributors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

The local S2-GRiTS project informed the configuration → planning → acquisition →
cube → catalogue/provenance organization. No S2-GRiTS source code was copied.
This does not imply GRiTS-Resolver v7 compatibility.

ERA5 data are supplied by ECMWF / Copernicus and redistributed by NSF NCAR GDEX.
The [GDEX d633000 dataset](https://gdex.ucar.edu/datasets/d633000/) is identified by
[DOI 10.5065/BH6N-5N20](https://doi.org/10.5065/BH6N-5N20); its page specifies
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Software licensing does not replace data citation or attribution requirements.
The dataset acknowledgement states that it contains modified Copernicus Climate
Change Service information and that the European Commission and ECMWF are not
responsible for its use. Cite the dataset and acknowledge these providers in
scientific outputs.
