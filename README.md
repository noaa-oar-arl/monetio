![MONETIO logo](docs/assets/MONETIO-logo.png)

## The Model and ObservatioN Evaluation Tool I/O package

[![CI status](https://github.com/noaa-oar-arl/monetio/actions/workflows/ci.yml/badge.svg)](https://github.com/noaa-oar-arl/monetio/actions/workflows/ci.yml)
[![Documentation status](https://readthedocs.org/projects/monetio/badge/?version=develop)](https://monetio.readthedocs.io)
[![conda-forge package version](https://img.shields.io/conda/vn/conda-forge/monetio)](https://anaconda.org/conda-forge/monetio)

This is a tool developed at NOAA ARL to handle I/O operations for atmospheric composition for Python.
It was originally part of the Model and ObservatioN Evaluation Tool ([MONET](https://github.com/noaa-oar-arl/monet); see Baker and Li (2017)).

Please refer to <https://monetio.readthedocs.io> for the documentation.

### Supported platforms

MONETIO officially supports Linux and macOS. Windows is not an officially supported or CI-tested platform.

Check [the `develop` branch](https://github.com/noaa-oar-arl/monetio/tree/develop) for the most recent updates.
In most cases, pull requests should target this branch.

### Optional Rust readers

On `v1`, install the [Rust companion package](native/monetio-rust/README.md) from the checkout with
`pip install ./native/monetio-rust`. Pass `backend="rust"` to `monetio.load` for supported
tabular and HYSPLIT binary files. The companion documents which readers accept remote
inputs, their options, and CF-1.12 output.

### Reference

See [`CITATION.cff`](./CITATION.cff) for citation info or use [the GitHub support](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-citation-files).

### Disclaimer

This repository is a scientific product and is not official communication of the National Oceanic and Atmospheric Administration, or the United States Department of Commerce. All NOAA GitHub project code is provided on an "as is" basis and the user assumes responsibility for its use. Any claims against the Department of Commerce or Department of Commerce bureaus stemming from the use of this GitHub project will be governed by all applicable Federal law. Any reference to specific commercial products, processes, or services by service mark, trademark, manufacturer, or otherwise, does not constitute or imply their endorsement, recommendation or favoring by the Department of Commerce. The Department of Commerce seal and logo, or the seal and logo of a DOC bureau, shall not be used in any manner to imply endorsement of any commercial product or activity by DOC or the United States Government.
