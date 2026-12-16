## Offloading Zarr stacks to dCache tape

How long does it take to get a Zarr stack onto tape at SURF, and does packing it into a single file first help? This covers the **offloading** step only (writing to dCache and waiting until the data has a tape copy), not staging back from tape to disk. See [HPC-DAT/UseCase_CAROLINE#3](https://github.com/HPC-DAT/UseCase_CAROLINE/issues/3) for more details, including some discussion of the results.

Each stack is offloaded three ways: as the plain Zarr-like directory (`dir`), or first packed into one uncompressed `.zip` or `.tar`. The cases are synthetic stacks of random, incompressible chunks (1-10 GB, 100-10,000 files) and two existing CAROLINE stacks (amsterdam and assendelft).

### Contents

| Path | Description |
|---|---|
| `exp_tape_offload_zarr.ipynb` | Runs the benchmark and saves the results to `results/`. |
| `analyse_tape_offload.ipynb` | Reads `results`, prints a summary table and plots time per stage for the real and synthetic stacks. |
| `results/` | One CSV per run of the experiment notebook (one row per case and variant) |

### How to run 

The experiment notebook ran in JupyterLab on a Spider worker node (4 cores, Slurm job), started locally with [`jupyterdask`](https://github.com/RS-DAT/JupyterDaskOnSLURM). The Slurm template was adapted from `scripts/jupyterdask-spider.slurm` in [HPC-DAT/NAC2026_Workshops](https://github.com/HPC-DAT/NAC2026_Workshops), and runs JupyterLab inside that workshop's container image (`oras://ghcr.io/hpc-dat/nac2026_workshops:latest`).

To run it yourself you need:

- `ada_tokenfile` set to the path of a dCache macaroon config (kept outside the repo), which the notebook reads for the API token and `rclone` remote.
- `rclone` on the path (available on Spider).
- `TMPDIR` set, as it is inside a Slurm job (used for packing).
- `STACKS` (source Zarr stacks) and `TEST_ROOT` (a writable dCache tape directory) set for your project. 

N.B. the files will stay on tape until (manually) cleaned up!
