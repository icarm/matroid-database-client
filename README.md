Matroid Database Client
=======================


This repository contains tools for interacting with the matroid data
hosted at [matroids.icarm.cloud](https://matroids.icarm.cloud).


# iteratation

To iterate through the first 100 matroids of rank 3 on a ground set of size 13:

```
% cargo run --release --bin iterate 13 3 --start 0 --end 100
```
