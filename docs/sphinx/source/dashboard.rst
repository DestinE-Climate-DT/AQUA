.. _dashboard:

Dashboard
=========

General description and main components
---------------------------------------

AQUA can act as a backend for an online web application (a "dashboard") showing the results of the analysis of an experiment.

AQUA runs the diagnostics on the experiment output, collects the figures and publishes them, together with their metadata,
to a remote storage. The website which displays this content is not part of AQUA: any dashboard able to read
the published files (see :ref:`push_content`) can be used.

The pipeline is composed of the following components:

1.  The ``aqua analysis`` command runs several diagnostics for a single experiment on the HPC.
    It stores the figures of each diagnostic in a subdirectory of
    ``<outputdir>/<catalog>/<model>/<exp>/<realization>``, together with
    an ``experiment.yaml`` file with metadata about the experiment (extracted from the catalog entry).

    See the :ref:`aqua_analysis` section for more details.

2.  The ``aqua push`` command collects the figures from the ``aqua analysis`` output directory,
    creates the ``content.yaml`` and ``content.json`` files describing them and publishes everything
    to an S3 bucket (LUMI-O for DestinE) or to a directory through ``rsync``.
    It also updates the ``content/experiments.yaml`` file listing the available experiments.

    See the :ref:`aqua_push` section for more details.

3.  **(optional, not used in the ClimateDT workflow)** The ``submit-aqua-web.py`` script submits several
    ``aqua analysis`` jobs in parallel to the HPC queue, for a list of experiments,
    and can then publish the figures with ``aqua push``.

    See the :ref:`submit-aqua-web` section for more details.

.. _aqua_push:

Publishing figures and documentation to a remote site
-----------------------------------------------------

AQUA figures produced by the analysis can be uploaded to a remote site for display on a dashboard.
The installed AQUA command line tool can push figures directly.

Basic usage
^^^^^^^^^^^

.. code-block:: bash

    aqua push [OPTIONS] INDIR EXPS

This command pushes the figures produced by the AQUA analysis to a remote site.
``INDIR`` is the directory containing the output, e.g. ``~/work/aqua-analysis/output``.
``EXPS`` is the experiment to push, as ``catalog/model/experiment[/realization]``
(e.g. ``climatedt-gen2/IFS-NEMO-5km/baseline-hist/r1``; the realization is ``r1`` if omitted),
or a text file containing a list of experiments.
Each line of the file starts with ``catalog model experiment`` and optionally ``realization`` (default ``r1``).
Trailing metadata columns such as ``kind`` and ``source`` are ignored.
With ``--no-ensemble``, only the first three columns are used.

By default the figures are pushed to an S3 bucket on LUMI-O, which requires AWS credentials
(see :ref:`push_credentials`). With ``--rsync`` they are sent to a directory instead and no credentials
for the object store are needed (see :ref:`push_local`).

Additional options
^^^^^^^^^^^^^^^^^^

.. option:: -b <bucket>, --bucket <bucket>

    The S3 bucket to use (default ``aqua-web``).

.. option:: -c <configfile>, --config <configfile>

    Alternate grouping configuration file (default is ``analysis/config.grouping.yaml``
    under ``AQUA_CONFIG`` or ``~/.aqua``).

.. option:: --no-ensemble

    Compatibility flag to process experiments with old 3-level structure (``catalog/model/experiment``).

.. option:: -f <format>, --format <format>

    Specify image formats to transfer, using a comma-separated list (default is 'pdf,png,svg').

.. option:: -h, --help

    Display the help and exit.

.. option:: -l <level>, --loglevel <level>

    Set the log level to DEBUG, INFO, WARNING, ERROR, or CRITICAL (case insensitive).
    Default is INFO.
    Use INFO to log progress and successful completion, or DEBUG to log individual transferred files.

.. option:: -s <target>, --rsync <target>

    Rsync target (takes priority over the S3 bucket if specified), either remote,
    e.g. ``--rsync user@myremotemachine.csc.fi:/path/to/my/dest/dir``, or a local directory.

Returns
^^^^^^^

When pushing to an S3 bucket, the command returns 0 if the upload was successful, 1 if the credentials are not valid,
2 if the bucket does not exist and 3 for other errors.
If the ``--rsync`` option is used, a failed transfer returns the exit code of the ``rsync`` command.

.. _push_content:

Published content
^^^^^^^^^^^^^^^^^

The same directory tree is created in the S3 bucket or in the rsync target:

.. code-block:: text

    content/
    ├── experiments.yaml
    └── <format>/<catalog>/<model>/<exp>/<realization>/
        ├── <figures>
        ├── content.yaml
        ├── content.json
        ├── experiment.yaml
        └── last_update.txt

- ``experiments.yaml`` lists all the published experiments. The existing file is retrieved from the destination
  and updated at each push, so that experiments published earlier are kept.
- ``<format>`` is one of ``pdf``, ``png`` and ``svg``. The figures of all the diagnostics of an experiment
  are stored together in the same directory.
- ``content.yaml`` and ``content.json`` contain the experiment metadata, the metadata stored in each figure file
  and the grouping of the figures (see :ref:`push_grouping`).
- ``experiment.yaml`` is the experiment metadata file written by ``aqua analysis``.
- ``last_update.txt`` records when, by whom and from which machine the experiment was published.

.. _push_local:

Publishing without LUMI-O
^^^^^^^^^^^^^^^^^^^^^^^^^

To inspect the published content without access to LUMI-O, or to serve it from another machine,
use the ``--rsync`` option with an existing directory as target:

.. code-block:: bash

    mkdir -p ~/aqua-dashboard
    aqua push --rsync ~/aqua-dashboard ~/work/aqua-analysis/output climatedt-gen2/IFS-NEMO-5km/baseline-hist/r1

In this case the S3 bucket is never contacted and no AWS credentials are needed.
The target can then be used as the data source of a locally running dashboard.

.. note::

    This requires ``rsync`` version 3 or later. The ``rsync`` shipped with recent versions of macOS (``openrsync``)
    does not support the options used by ``aqua push``.

.. _push_grouping:

Grouping configuration file
^^^^^^^^^^^^^^^^^^^^^^^^^^^

The file ``config.grouping.yaml`` in the AQUA analysis configuration describes how to group diagnostics on the remote site.
It is used to create the ``content.yaml`` and ``content.json`` files for each experiment.
A custom config file can be passed with the ``-c`` option.


.. _push_credentials:

AWS credentials file
^^^^^^^^^^^^^^^^^^^^

The best way to store the credentials is by setting up a ``.aws/credentials`` file in the home directory.
As an example, the file should look like this:

.. code-block:: yaml

    [default]
    aws_access_key_id = 5RQ83GL0NJ4XXC72Y9VK
    aws_secret_access_key = DZW9SaKtIhRqYXXX3P2Sbv0te2Lb4R0kTxCsTEoc

The ``aws_access_key_id`` and ``aws_secret_access_key`` are the AWS credentials for the LUMI-O S3 bucket (the tokens above are fake).
As an alternative, set the environment variables ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY``
(the endpoint url ``https://lumidata.eu`` for LUMI-O is used by default).


.. _push_s3:

Pushing to LUMI-O or another S3 bucket
--------------------------------------

Tool to upload the contents of a directory or a single file to an S3 bucket.
The AWS credentials can be stored in the ``~/.aws/credentials`` file or in environment variables ``AWS_ACCESS_KEY_ID`` and ``AWS_SECRET_ACCESS_KEY`` or passed as arguments.

.. warning::

    This is a basic utility used by ``aqua push`` (but you could also use it directly).
    Do not use this to push the results of AQUA analysis to the remote site but rather
    use ``aqua push`` described above.

Basic usage
^^^^^^^^^^^

.. code-block:: bash

    python -m aqua.core.console.push_s3 <bucket_name> <source> [-d <destination>] [--aws_access_key_id <aws_access_key_id>] [--aws_secret_access_key <aws_secret_access_key>] [--endpoint_url <endpoint_url>]

Options
^^^^^^^

.. option:: <bucket_name>

    The name of the S3 bucket.

.. option:: <source>

    The path to the directory or file to upload.

.. option:: -d <destination>, --destination <destination>

    Optional destination path.

.. option:: -g, --get

    Flag to download a single file from the S3 bucket instead of uploading.
    When this option is used, the ``-d`` flag is meant as the path on the destination
    bucket and the source is the name of the local file to write to.

.. option:: -k <aws_access_key_id>, --aws_access_key_id <aws_access_key_id>

    AWS access key ID.

.. option:: -s <aws_secret_access_key>, --aws_secret_access_key <aws_secret_access_key>

    AWS secret access key.

.. option:: --endpoint_url <endpoint_url>

    Custom endpoint URL for S3. Default is https://lumidata.eu.

Returns
^^^^^^^

The script returns 0 if the upload was successful, 1 if the credentials are not valid, 2 if the bucket does not exist and 3 for other errors.

.. _submit-aqua-web:

Multiple experiment analysis submitter
--------------------------------------

A wrapper to submit to a SLURM queue the analysis of multiple experiments
in parallel, optionally followed by the publication of the figures with ``aqua push``.
The script is available in the ``cli/aqua-web`` folder of the AQUA source code.

Basic usage
^^^^^^^^^^^

.. code-block:: bash

    python ./submit-aqua-web.py EXPLIST

This will read a text file EXPLIST containing a list of experiments in the format

.. code-block:: text

    # List of experiments to analyze in the format
    # catalog model exp realization kind [source]

    climatedt-gen2 IFS-NEMO-5km baseline-hist r1 default
    climatedt-gen2 IFS-NEMO-5km projections-ssp370 r1 climatedt-projections-cmip6
    climatedt-gen2 ICON-5km baseline-hist r1 default lra-r100-monthly

A sample file ``aqua-web.experiment.list`` is provided in the same folder.
``kind`` is the experiment kind passed to ``aqua analysis``; use ``--no-kind`` for list files without this column
and ``--no-ensemble`` for list files without the realization.
Specifying the source is optional: the default is the one set in the configuration file.

Before using the script you will need to specify details for SLURM, the output and log directories and the defaults
for the experiment in the configuration file ``config.aqua-web.yaml``. This file is searched in the AQUA configuration
directory, in the current directory and finally in the folder of the script.

It is possible to run the analysis on a single experiment specifying catalog, model, experiment and source
with the arguments ``--catalog``, ``-m``, ``-e`` and ``-s`` respectively.
The arguments which are not specified are taken from the configuration file.

Adding the ``-p`` or ``--push`` flag will submit an additional job, which publishes the results with ``aqua push``
once the analysis jobs are completed.

By default the jobs run AQUA from the container; the ``-n`` flag uses the local AQUA installation instead.
The ``-f`` flag, meant for maintenance and debugging, writes the output of the analysis to a fresh temporary directory.

Options
^^^^^^^

.. option:: -c <config>, --config <config>

    The configuration file to use. Default is ``config.aqua-web.yaml``.

.. option:: -m <model>, --model <model>

    Specify a single model to be processed (alternative to specifying the experiment list).

.. option:: -e <exp>, --exp <exp>

    Experiment to be processed.

.. option:: -s <source>, --source <source>

    Source to be processed.

.. option:: --catalog <catalog>

    The catalog to be processed.

.. option:: -k <kind>, --kind <kind>

    Experiment kind to be passed to ``aqua analysis`` command.

.. option:: --no-kind

    Use legacy list files with no kind.

.. option:: --no-ensemble

    Specifies that the old 3-level ensemble structure (catalog/model/experiment) should be used instead
    of the default one (catalog/model/experiment/realization).

.. option:: --realization <realization>

    Used to specify the realization of the experiment.
    If a single experiment is specified, and ``--realization`` is not specified,
    "r1" will be assumed as the realization by default.

.. option:: --serial

    Run in serial mode (no dask cluster will be started). This is passed to the ``aqua analysis`` command.

.. option:: -x <max>, --max <max>

    Maximum number of jobs to submit without dependency.

.. option:: -t <template>, --template <template>

    Template jinja file for the analysis slurm job. Default is ``aqua-web.job.j2``.

.. option:: --template-push <template>

    Template jinja file for the push slurm job. Default is ``aqua-web.push.job.j2``.

.. option:: -d, --dry

    Perform a dry run for debugging (no job submission). Sets also ``loglevel`` to 'debug'.

.. option:: -l <loglevel>, --loglevel <loglevel>

    Logging level.

.. option:: -p, --push

    Flag to publish the figures with ``aqua push`` after the analysis.

.. option:: -f, --fresh

    Flag to use a fresh temporary output directory for the analysis generation.

.. option:: -n, --native

    Flag to use the native (local) AQUA version (default is the container version).

.. option:: -j <jobname>, --jobname <jobname>

    Alternative prefix for the job name (the default is specified in the config file).
