![Greengage](ggdb_32x32.svg)

Greengage Database (GPDB) is an advanced, fully featured, open
source data warehouse, based on PostgreSQL. It provides powerful and rapid analytics on
petabyte scale data volumes. Uniquely geared toward big data
analytics, Greengage Database is powered by the world’s most advanced
cost-based query optimizer delivering high analytical query
performance on large data volumes.

The Greengage project is released under the [Apache 2
license](http://www.apache.org/licenses/LICENSE-2.0). We want to thank
all our past and present community contributors and are really interested in
all new potential contributions. For the Greengage Database community
no contribution is too small, we encourage all types of contributions.

## Overview

A Greengage cluster consists of a __coordinator__ server, and multiple
__segment__ servers. All user data resides in the segments, the coordinator
contains only metadata. The coordinator server, and all the segments, share
the same schema.

Users always connect to the coordinator server, which divides up the query
into fragments that are executed in the segments, and collects the results.

More information can be found on the [project website](https://greengagedb.org/).

## Building Greengage Database with GPORCA
GPORCA is a cost-based optimizer which is used by Greengage Database in
conjunction with the PostgreSQL planner.  It is also known as just ORCA, and
Pivotal Optimizer. The code for GPORCA resides src/backend/gporca. It is built
automatically by default.

### Installing dependencies (for macOS developers)
Follow [these macOS steps](README.macOS.md) for getting your system ready for GPDB

### Installing dependencies (for Linux developers)
Follow [appropriate linux steps](README.Linux.md) for getting your system ready for GPDB

### Build the database

```sh
# Initialize and update submodules in the repository
git submodule update --init --recursive
```

The following methods install the database into the home directory, which a
regular user can write.

For a development build with assertions and debug symbols, use the `devel`
target of the `gpAux` build system.

```sh
make devel -C gpAux DEVPATH="$HOME/greengage-db-devel" PARALLEL_MAKE_OPTS=-j8
```

For a release build, use the `dist` target.

```sh
make dist -C gpAux GPROOT="$HOME" PARALLEL_MAKE_OPTS=-j8
```

To choose the configure options yourself, run `configure` directly.

```sh
./configure --with-perl --with-python --with-libxml --with-gssapi --prefix="$HOME/greengage-db-devel"
make -j8
make -j8 install
```

The `devel` target uses `DEVPATH` as its configure prefix. When it runs
`configure`, it first removes the installation directory. It reuses an existing
configuration, so run `make distclean` before changing `DEVPATH`. The `dist`
target uses `$GPROOT/greengage-db-devel` as its configure prefix. Both targets
append linker flags to `src/pl/plpython/Makefile` and `src/pl/plperl/GNUmakefile`,
and `git status` will show those tracked files as modified.

Start the demo cluster after the installation.

```sh
# Bring in greengage environment into your running shell
source ~/greengage-db-devel/greengage_path.sh

# Start demo cluster
make create-demo-cluster
# (gpdemo-env.sh contains __PGPORT__ and __COORDINATOR_DATA_DIRECTORY__ values)
source gpAux/gpdemo/gpdemo-env.sh
```

The directory, the TCP ports, the number of segments, and the existence of
standbys for segments and coordinator for the demo cluster can be changed
on the fly.
Instead of `make create-demo-cluster`, consider:

```sh
DATADIRS=/tmp/gpdb-cluster PORT_BASE=5555 NUM_PRIMARY_MIRROR_PAIRS=1 WITH_MIRRORS=false make create-demo-cluster
```

If you want to clean all generated files
```sh
make distclean
```

## Running tests

* The default regression tests

```sh
make installcheck-world
```

* To turn GPORCA off and use the PostgreSQL planner for query optimization:

```sh
PGOPTIONS='-c optimizer=off' make installcheck-world
```

* The TCP port for the regression test can be changed:

```sh
PGPORT=5555 make installcheck-world
```

* The top-level target __installcheck-world__ will run all regression
  tests in GPDB against the running cluster. For testing individual
  parts, the respective targets can be run separately.

* The PostgreSQL __check__ target does not work. Setting up a
  Greengage cluster is more complicated than a single-node PostgreSQL
  installation, and no-one's done the work to have __make check__
  create a cluster. Create a cluster manually or use gpAux/gpdemo/
  (example below) and run the toplevel __make installcheck-world__
  against that. Patches are welcome!

* The PostgreSQL __installcheck__ target does not work either, because
  some tests are known to fail with Greengage. The
  __installcheck-good__ schedule in __src/test/regress__ excludes those
  tests.

* When adding a new test, please add it to one of the GPDB-specific tests,
  in greengage_schedule, rather than the PostgreSQL tests inherited from the
  upstream. We try to keep the upstream tests identical to the upstream
  versions, to make merging with newer PostgreSQL releases easier.

* Tests require a UTF-8 compatible locale. Ensure your system is set up
  correctly before making the test cluster, e.g., `export LANG=en_US.UTF-8`.

## Alternative Configurations

### Building GPDB without GPORCA

Currently, GPDB is built with GPORCA by default. If you want to build GPDB
without GPORCA, configure requires `--disable-orca` flag to be set. The `gpAux`
targets take it through `CONFIGURE_FLAGS`.
```sh
# Clean environment
make distclean

# Build with the gpAux system
CONFIGURE_FLAGS=--disable-orca make devel -C gpAux DEVPATH="$HOME/greengage-db-devel" PARALLEL_MAKE_OPTS=-j8

# Or configure directly
./configure --disable-orca --with-perl --with-python --with-libxml --prefix="$HOME/greengage-db-devel"
```

### Building GPDB with Python3 enabled

GPDB supports Python3 with plpython3u UDF

See [how to enable Python3](src/pl/plpython/README.md) for details.

### Building GPDB with AddressSanitizer (ASan)

To hunt memory bugs (out-of-bounds reads/writes, use-after-free, double
free), build with `--enable-asan`. It instruments C and C++ (including
GPORCA) alike, puts the sanitizer runtime on every link line, keeps
compiler warnings from failing the build, and defaults optimization to
`-O1`; your own `CFLAGS`/`CXXFLAGS` still override. GCC 13 or newer is
required, as in Ubuntu 24.04: with an older one the management tools hang
when they run `ps`.

```
./configure --enable-asan --enable-debug --enable-cassert --prefix=/usr/local/gpdb-asan
make -j8 && make -j8 install
```

With `gpAux`, pass `CONFIGURE_FLAGS=--enable-asan`; add `GPDBGOPT=on` to the
`devel` target to get `-O1` instead of `-O0`.

The build takes care of the runtime setup, so a demo cluster can be created
as usual:

* Every Greengage executable has
  `detect_leaks=0:abort_on_error=1:detect_odr_violation=1` built in.
  Leak checking must stay off: short-lived commands such as
  `postgres --gp-version` would exit with code 23 and fail `gpinitsystem`.
  The ODR check is relaxed to globals of different sizes, because the
  regression test library carries its own copy of libpq globals.
  These defaults also reach processes that `gpinitsystem` starts over ssh
  without your environment. `ASAN_OPTIONS` overrides them flag by flag.
* `make install` writes `$GPHOME/etc/environment.d/50-asan.conf`, which
  `greengage_path.sh` sources on every host. It preloads the GCC sanitizer
  runtime, because the management tools load the instrumented libpq into
  Python through psycopg2, and turns off leak checking for the
  uninstrumented programs that now run with it.

Reports go to standard error, so they end up in the server logs (`log/` and
`pg_log/` in the data directories) and in test output. Search for
`ERROR: AddressSanitizer`: a test run that passes may still have found bugs.
To get one file per process instead, export
`ASAN_OPTIONS=detect_leaks=0:log_path=/tmp/asan/asan` with an existing
directory; it only applies to processes that inherit the variable. Without
`detect_leaks=0` the Python tools fail on leak reports. Instrumented servers
start slower, so `export PGCTLTIMEOUT=300` helps `pg_ctl`.

ASan sees a palloc chunk only while it is free and not yet handed out
again: `palloc()` of the same size takes the freed chunk back, and a read
through a stale pointer then goes unreported. To catch those too, add
`CPPFLAGS=-DALLOCSET_MALLOC_EVERY_CHUNK` to the configure flags (with
`gpAux`, to `CONFIGURE_FLAGS`). Every chunk of an AllocSet then is a
`malloc()` block of its own, which `pfree()` frees into ASan's quarantine.
The executables' built-in options add `quarantine_size_mb=16` and
`malloc_context_size=15` to bound the memory this takes. Code that decides
by the memory it has allocated, such as a hash aggregate before it spills,
decides differently, so some regression tests differ without a bug: judge
such a run by its ASan reports and failed assertions.

### Building GPDB client tools on Windows

See [Building GPDB client tools on Windows](README.Windows.md) for details.

## Development with Vagrant

There is a Vagrant-based [quickstart guide for developers](src/tools/vagrant/README.md).

## Code layout

The directory layout of the repository follows the same general layout
as upstream PostgreSQL. There are changes compared to PostgreSQL
throughout the codebase, but a few larger additions worth noting:

* __gpMgmt/__

  Contains Greengage-specific command-line tools for managing the
  cluster. Scripts like gpinit, gpstart, gpstop live here. They are
  mostly written in Python.

* __gpAux/__

  Contains Greengage-specific release management scripts, and vendored
  dependencies. Some additional directories are submodules and will be
  made available over time.

* __gpcontrib/__

  Much like the PostgreSQL contrib/ directory, this directory contains
  extensions such as gpfdist which are Greengage-specific.

* __doc/__

  In PostgreSQL, the user manual lives here. In Greengage, the user
  manual is maintained separately and only the reference pages used
  to build man pages are here.

* __ci/__

  Contains configuration files for the GPDB continuous integration system.

* __src/backend/cdb/__

  Contains larger Greengage-specific backend modules. For example,
  communication between segments, turning plans into parallelizable
  plans, mirroring, distributed transaction and snapshot management,
  etc. __cdb__ stands for __Cluster Database__ - it was a workname used in
  the early days. That name is no longer used, but the __cdb__ prefix
  remains.

* __src/backend/gpopt/__

  Contains the so-called __translator__ library, for using the GPORCA
  optimizer with Greengage. The translator library is written in C++
  code, and contains glue code for translating plans and queries
  between the DXL format used by GPORCA, and the PostgreSQL internal
  representation.

* __src/backend/gporca/__

  Contains the GPORCA optimizer code and tests. This is written in C++. See
  [README.md](src/backend/gporca/README.md) for more information and how to
  unit-test GPORCA.
* __src/backend/fts/__

  FTS is a process that runs in the coordinator node, and periodically
  polls the segments to maintain the status of each segment.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md)

## Documentation

For Greengage Database documentation, please check the
[online documentation](http://docs.greengagedb.org/).

For further information beyond the scope of this README, please see
[our wiki](https://github.com/GreengageDB/greengage/wiki)
