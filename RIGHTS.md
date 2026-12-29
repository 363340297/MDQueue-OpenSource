# License and project origins

Copyright (c) 2026 Le Zhong

The MDQueue source, interface, documentation, tests and synthetic argon example in this distribution are covered by the [MIT License](LICENSE). Retain the copyright and permission notice in copies or substantial portions of this software.

Three components adapt earlier work from the original in-house MDQueue project.

| Module in `mdqueue_core/` | Origin and scope |
|---|---|
| `checkpoint.py` | Managed runner checks for checkpoint and output continuity |
| `observations.py` | Matching runtime observations to a job and estimating progress |
| `progress.py` | Reading the simulation clock from a bounded GROMACS log |

The distribution contains no job histories or research datasets. Operators supply their own approved inputs. External programs and libraries have separate terms. See [external components](NOTICES.md).
