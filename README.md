# Mock Gaia DR4 catalogs: quickstart

Notebook and helper for querying the h277, m12i and AGAMA mock *Gaia* DR4 catalogs over HTTP, without downloading them.
Documentation, plots and upload status: **https://eputney.io/dr4mocks/**

[![Open in Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/EricPutney/dr4mocks/blob/main/quickstart.ipynb)
[![Binder](https://mybinder.org/badge_logo.svg)](https://mybinder.org/v2/gh/EricPutney/dr4mocks/main?labpath=quickstart.ipynb)

```python
import dr4mocks
con = dr4mocks.connect(chunks=10)
con.sql("SELECT phot_g_mean_mag_obs, parallax_obs FROM agama_dr4 WHERE has_rv").df()
```

Preliminary data, shared ahead of publication for the Gaia DR4 sprint. Please get in touch before using it in a paper or talk.
