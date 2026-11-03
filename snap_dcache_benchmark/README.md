# SNAP Coregistration Benchmark

This benchmark evaluates the performance of SNAP coregistration from SPIDER project space and dCache.

One pair (20211215-20260111) coregistration is performed by executing the SNAP graph. The differences are 1) where the input data is sourced from, and 2) where the output is stored. The dCache test reads raw data from dCache and writes to dCache as well. This is done by editing the input and output paths in the SNAP graph XML file.

The dCache path is exposed by the following rclone command, which is needed in the dCache test: `run-snap-graph-dcache.sh`:

```sh
rclone --config=$HOME/macaroon/maca_caroline.conf \
  mount maca_caroline:/disk/Data/ $HOME/dcache \
  --vfs-cache-mode full \
  --daemon
```

The conclusion is: **There is almost no performance difference between using project space and dCache.**

## Project Space test

- run-snap-graph.sh: slurm job file for project space test
- PROCESSID-1-20211215-20260111-graph.xml: SNAP graph XML file for project space test
- slurm-41761621-proj-space.out: slurm output for project space test

## dCache test

- run-snap-graph-dcache.sh: slurm job file for dCache test, including the rclone mount command for dCache.
- PROCESSID-1-20211215-20260111-graph-dcache.xml: SNAP graph XML file for dCache test, with edited input and output paths for dCache. The path is empty initially and is mounted by the rclone mount command.
- slurm-41761621-dcache.out: slurm output for dCache test