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

Greengage is maintained by a core team of developers with commit rights to the
[main gpdb repository](https://github.com/GreengageDB/greengage) on GitHub. At the
same time, we are very eager to receive contributions from anybody in the wider
Greengage community. This section covers all you need to know if you want to see
your code or documentation changes be added to Greengage and appear in the
future releases.

### Getting started

Greengage is developed on GitHub, and anybody wishing to contribute to it will
have to [have a GitHub account](https://github.com/signup/free) and be familiar
with [Git tools and workflow](https://wiki.postgresql.org/wiki/Working_with_Git).
It is also recommend that you follow the [developer's mailing list](https://greengagedb.org/community/)
since some of the contributions may generate more detailed discussions there.

Once you have your GitHub account, [fork](https://github.com/GreengageDB/greengage/fork)
this repository so that you can have your private copy to start hacking on and to
use as source of pull requests.

Anybody contributing to Greengage has to be covered by either the Corporate or
the Individual Contributor License Agreement. If you have not previously done
so, please fill out and submit the [Contributor License Agreement](https://cla.greengagedb.org/sign/greengage).
Note that we do allow for really trivial changes to be contributed without a
CLA if they fall under the rubric of [obvious fixes](https://cla.pivotal.io/about#obvious-fixes).
However, since our GitHub workflow checks for CLA by default you may find it
easier to submit one instead of claiming an "obvious fix" exception.

### Licensing of Greengage contributions

If the contribution you're submitting is original work, you can assume that Pivotal
will release it as part of an overall Greengage release available to the downstream
consumers under the Apache License, Version 2.0. However, in addition to that, Pivotal
may also decide to release it under a different license (such as [PostgreSQL License](https://www.postgresql.org/about/licence/) to the upstream consumers that require it. A typical example here would be Pivotal
upstreaming your contribution back to PostgreSQL community (which can be done either
verbatim or your contribution being upstreamed as part of the larger changeset).

If the contribution you're submitting is NOT original work you have to indicate the name
of the license and also make sure that it is similar in terms to the Apache License 2.0.
Apache Software Foundation maintains a list of these licenses under [Category A](https://www.apache.org/legal/resolved.html#category-a). In addition to that, you may be required to make proper attribution in the
[NOTICE file](https://github.com/GreengageDB/greengage/blob/main/NOTICE) similar to [these examples](https://github.com/GreengageDB/greengage/blob/main/NOTICE#L278).

Finally, keep in mind that it is NEVER a good idea to remove licensing headers from
the work that is not your original one. Even if you are using parts of the file that
originally had a licensing header at the top you should err on the side of preserving it.
As always, if you are not quite sure about the licensing implications of your contributions,
feel free to reach out to us on the developer mailing list.

### Coding guidelines

Your chances of getting feedback and seeing your code merged into the project
greatly depend on how granular your changes are. If you happen to have a bigger
change in mind, we highly recommend engaging on the developer's mailing list
first and sharing your proposal with us before you spend a lot of time writing
code. Even when your proposal gets validated by the community, we still recommend
doing the actual work as a series of small, self-contained commits. This makes
the reviewer's job much easier and increases the timeliness of feedback.

When it comes to C and C++ parts of Greengage, we try to follow
[PostgreSQL Coding Conventions](https://www.postgresql.org/docs/devel/source.html).
In addition to that we require that:
   * All Python code passes [Pylint](https://www.pylint.org/)
   * All Go code is formatted according to [gofmt](https://golang.org/cmd/gofmt/)

We recommend using ```git diff --color``` when reviewing your changes so that you
don't have any spurious whitespace issues in the code that you submit.

All new functionality that is contributed to Greengage should be covered by regression
tests that are contributed alongside it. If you are uncertain on how to test or document
your work, please raise the question on the gpdb-dev mailing list and the developer
community will do its best to help you.

At the very minimum you should always be running
```make installcheck-world```
to make sure that you're not breaking anything.

### Changes applicable to upstream PostgreSQL

If the change you're working on touches functionality that is common between PostgreSQL
and Greengage, you may be asked to forward-port it to PostgreSQL. This is not only so
that we keep reducing the delta between the two projects, but also so that any change
that is relevant to PostgreSQL can benefit from a much broader review of the upstream
PostgreSQL community. In general, it is a good idea to keep both code bases handy so
you can be sure whether your changes may need to be forward-ported.

### Submission timing

To improve the odds of the right discussion of your patch or idea happening, pay attention
to what the community work cycle is. For example, if you send in a brand new idea in the
beta phase of a release, we may defer review or target its inclusion for a later version.
Feel free to ask on the mailing list to learn more about the Greengage release policy and timing.

### Patch submission

Once you are ready to share your work with the Greengage core team and the rest of
the Greengage community, you should push all the commits to a branch in your own
repository forked from the official Greengage and
[send us a pull request](https://help.github.com/articles/about-pull-requests/).

We welcome submissions which are work in-progress in order to get feedback early
in the development process.  When opening the pull request, select "Draft" in
the dropdown menu when creating the PR to clearly mark the intent of the pull
request. Prefixing the title with "WIP:" is also good practice.

All new features should be submitted against the main branch. Bugfixes
should too be submitted against main unless they only exist in a supported
back-branch. If the bug exists in both main and back-branches, explain this
in the PR description.

### Validation checks and CI

Once you submit your pull request, you will immediately see a number of validation
checks performed by our automated CI pipelines. There also will be a CLA check
telling you whether your CLA was recognized. If any of these checks fails, you
will need to update your pull request to take care of the issue. Pull requests
with failed validation checks are very unlikely to receive any further peer
review from the community members.

Keep in mind that the most common reason for a failed CLA check is a mismatch
between an email on file and an email recorded in the commits submitted as
part of the pull request.

If you cannot figure out why a certain validation check failed, feel free to
ask on the developer's mailing list, but make sure to include a direct link
to a pull request in your email.

### Patch review

A submitted pull request with passing validation checks is assumed to be available
for peer review. Peer review is the process that ensures that contributions to Greengage
are of high quality and align well with the road map and community expectations. Every
member of the Greengage community is encouraged to review pull requests and provide
feedback. Since you don't have to be a core team member to be able to do that, we
recommend following a stream of pull reviews to anybody who's interested in becoming
a long-term contributor to Greengage. As [Linus would say](https://en.wikipedia.org/wiki/Linus's_Law)
"given enough eyeballs, all bugs are shallow".

One outcome of the peer review could be a consensus that you need to modify your
pull request in certain ways. GitHub allows you to push additional commits into
a branch from which a pull request was sent. Those additional commits will be then
visible to all of the reviewers.

A peer review converges when it receives at least one +1 and no -1s votes from
the participants. At that point you should expect one of the core team
members to pull your changes into the project.

Greengage prides itself on being a collaborative, consensus-driven environment.
We do not believe in vetoes and any -1 vote casted as part of the peer review
has to have a detailed technical explanation of what's wrong with the change.
Should a strong disagreement arise it may be advisable to take the matter onto
the mailing list since it allows for a more natural flow of the conversation.

At any time during the patch review, you may experience delays based on the
availability of reviewers and core team members. Please be patient. That being
said, don't get discouraged either. If you're not getting expected feedback for
a few days add a comment asking for updates on the pull request itself or send
an email to the mailing list.

### Direct commits to the repository

On occasion you will see core team members committing directly to the repository
without going through the pull request workflow. This is reserved for small changes
only and the rule of thumb we use is this: if the change touches any functionality
that may result in a test failure, then it has to go through a pull request workflow.
If, on the other hand, the change is in the non-functional part of the code base
(such as fixing a typo inside of a comment block) core team members can decide to
just commit to the repository directly.

## Documentation

For Greengage Database documentation, please check the
[online documentation](http://docs.greengagedb.org/).

For further information beyond the scope of this README, please see
[our wiki](https://github.com/GreengageDB/greengage/wiki)
