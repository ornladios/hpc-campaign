#!/usr/bin/env python3

import argparse
import sys
from os.path import basename

__accepted_commands__ = [
    "delete",
    "info",
    "data",
    "text",
    "tar",
    "schema",
    "image",
    "video",
    "scalar-field",
    "visualization-sequence",
    "add-archival-storage",
    "archived-replica",
    "time-series",
    "upgrade",
    "vacuum",
    "remove-history",
]
__accepted_commands_str__ = " | ".join(__accepted_commands__)

prog_default = basename(sys.argv[0])


class ArgParser:
    """
    Process command-line arguments for the campaign manager

    Usage:
        from hpc_campaign_manager_args import Args
        parser = ArgParser()
        while parser.parse_next_command():
            ... use x.args for argparse namespace

    """

    def __init__(self, args=sys.argv[1:], prog: str | None = prog_default):
        self.parsers = self.setup_args(prog=prog)
        self.commandlines = self.divide_cmdline(__accepted_commands__, args=args)
        self.args = self.parse_args_main(self.parsers["main"], self.commandlines[0])
        self.cmdidx = 1
        self.prev_command = None

    def parse_next_command(self) -> bool:
        if self.cmdidx < len(self.commandlines):
            if self.prev_command is not None:
                self.remove_prev_args(self.prev_command, self.args)
            cmdline = self.commandlines[self.cmdidx]
            self.args = self.parse_args_command(self.args, self.parsers[cmdline[0]], cmdline)
            self.cmdidx += 1
            if self.args.command == "data":
                self.check_args_data(self.args)
            elif self.args.command == "text":
                self.check_args_text(self.args)
            self.prev_command = cmdline[0]
            return True
        return False

    def divide_cmdline(self, commands: list, args=sys.argv[1:]):
        # Divide argv by commands
        split_argv: list[list[str]] = [[]]
        for c in args:
            if c in commands:
                split_argv.append([c])
            else:
                split_argv[-1].append(c)
        return split_argv

    def parse_args_main(self, parser, argv) -> argparse.Namespace:
        args = parser.parse_args(argv)  # Without command
        return args

    def parse_args_command(self, args: argparse.Namespace, parser, argv) -> argparse.Namespace:
        # Parse one command
        # n = argparse.Namespace()
        # setattr(args, argv[0], n)
        args.command = argv[0]
        parser.parse_args(argv[1:], namespace=args)
        return args

    def check_args_data(self, args):
        if args.name is not None:
            if len(args.files) > 1:
                raise ValueError("Invalid arguments for data: when using --name <name>, only one file is allowed")

    def check_args_text(self, args):
        if args.name is not None:
            if len(args.files) > 1:
                raise ValueError("Invalid arguments for text: when using --name <name>, only one text file is allowed")

    # pylint: disable=too-many-locals,too-many-statements
    def setup_args(self, prog: str | None) -> dict:
        parser = argparse.ArgumentParser(
            prog=prog,
            formatter_class=argparse.RawDescriptionHelpFormatter,
            epilog="""
A campaign archive name without '.aca' extension will be forced to have '.aca'.
If it exists, 'campaignstorepath' in ~/.config/hpc-campaign/config.yaml will be used for
relative paths for <archive> names.
Multiple commands can be used in one run.
Type '%(prog)s <archive> <command> -h' for help on commands.
""",
        )
        parsers = {}
        parsers["main"] = parser
        parser.add_argument("--verbose", "-v", help="More verbosity", action="count", default=0)
        parser.add_argument("--campaign_store", "-s", help="Path to local campaign store", default=None)
        parser.add_argument("--hostname", "-n", help="Host name unique for hosts in a campaign")
        parser.add_argument("--keyfile", "-k", help="Key file to encrypt metadata")
        parser.add_argument(
            "--truncate", "-t", help="Truncate existing archive, i.e. start from scratch", action="store_true"
        )
        parser.add_argument(
            "--no-history",
            action="store_true",
            help="Create an ACA 0.8 publication archive without history; merging is unavailable",
        )
        # parser.add_argument("--s3_bucket", help="Bucket on S3 server", default=None)
        # parser.add_argument(
        #     "--s3_datetime",
        #     help="Datetime of data on S3 server in " "'2024-04-19 10:20:15 -0400' format",
        #     default=None,
        # )
        parser.add_argument(
            "archive",
            help="Campaign archive name or path, with .aca or without",
            default=None,
        )
        parser.add_argument("command", nargs="?", help=__accepted_commands_str__, default=None)

        # parser for the "delete" command
        parser_delete = argparse.ArgumentParser(
            prog=f"{prog} <archive> delete",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""Delete items from a campaign archive file.""",
        )
        parser_delete.add_argument("--uuid", nargs="+", metavar="id", help="Remove datasets by UUID")
        parser_delete.add_argument("--name", nargs="+", metavar="str", help="Remove datasets by name")
        parser_delete.add_argument("--replica", nargs="+", metavar="id", help="Remove replicas by ID number")

        parsers["delete"] = parser_delete

        # parser for the "info" command
        parser_info = argparse.ArgumentParser(
            prog=f"{prog} <archive> info",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""Print content of a campaign archive file.""",
            epilog="""
Listing format:
dataset:  uuid  type  date  representation-name
replica:  replica-id  modes  directory-id  [resolution]  size  date  name
file:     [encryption key]  size  date  [cheksum]  filename
  modes:  e - embedded in archive
          r - remote dataset
          k - encrypted with key (only inside the archive)
          a - dataset with accuracy notes
          A - archival location (no direct access to remote dataset)
          D - deleted from campaign archive (with --show_deleted option)
""",
        )
        parser_info.add_argument(
            "-r",
            "--list-replicas",
            help="List replicas for each dataset",
            action="store_true",
        )
        parser_info.add_argument(
            "-f",
            "--list-files",
            help="List files embedded in campaign archive",
            action="store_true",
        )
        parser_info.add_argument(
            "-i",
            "--images",
            help="Print image datasets and their visualization associations",
            action="store_true",
        )
        parser_info.add_argument("-d", "--show-deleted", help="Show deleted entries", action="store_true")
        parser_info.add_argument("-c", "--show-checksum", help="Show checksums of files", action="store_true")
        parsers["info"] = parser_info

        parser_tar = argparse.ArgumentParser(prog=f"{prog} <archive> tar")
        parser_tar.add_argument("file", help="Uncompressed TAR file")
        parser_tar.add_argument("index", nargs="?", help="Optional TAR index (only listed members are added)")
        parser_tar.add_argument("--include-patterns", nargs="+", help="Regular expressions matching member paths")
        parser_tar.add_argument("--exclude-patterns", nargs="+", help="Regular expressions matching member paths")
        parser_tar.add_argument("--host", help="Host of the final TAR location")
        parser_tar.add_argument("--directory", help="Directory of the final TAR location")
        parser_tar.add_argument(
            "--protocol", default="fs", choices=["fs", "https", "http", "ftp", "s3", "kronos", "hpss"]
        )
        parser_tar.add_argument("--no-vacuum", action="store_true", help="Skip compaction after import")
        parsers["tar"] = parser_tar

        # parser for the "data" command
        parser_data = argparse.ArgumentParser(
            prog=f"{prog} <archive> data",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add one or more data files to the archive. Data can be valid HDF5 or ADIOS2-BP files.
A temporary file is created from HDF5 files so one must have write access to /tmp.
""",
        )
        parsers["data"] = parser_data
        parser_data.add_argument("files", nargs="+", help="add ADIOS/HDF5 files manually")
        parser_data.add_argument(
            "--name",
            "-n",
            default=None,
            help="Representation name in the campaign hierarchy",
        )

        # parser for the "text" command
        parser_text = argparse.ArgumentParser(
            prog=f"{prog} <archive> text",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add one or more text files to the archive. They are always stored in the archive,
so be mindful about the size of the resulting archive. Text is stored compressed.
""",
        )
        parsers["text"] = parser_text
        parser_text.add_argument("files", nargs="+", help="add text files manually")
        parser_text.add_argument(
            "--name",
            "-n",
            default=None,
            help="Representation name in the campaign hierarchy",
        )
        parser_text.add_argument("--store", "-s", help="Store image in campaign", action="store_true")

        # parser for the "schema" command
        parser_schema = argparse.ArgumentParser(
            prog=f"{prog} <archive> schema",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Store a campaign ingestion schema as embedded __campaign_schema.yaml text.
""",
        )
        parsers["schema"] = parser_schema
        parser_schema.add_argument("schema_file", help="schema file to store in the campaign")

        # parser for the "image" command
        parser_image = argparse.ArgumentParser(
            prog=f"{prog} <archive> image",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add an image file to the archive (remote reference by default).
Multiple files with different resolutions can represent an image --name in the archive.
The archive can '--store' directly the image file, or store a --thumbnail with X,Y size.
""",
        )
        parsers["image"] = parser_image
        parser_image.add_argument("file", help="image file")
        parser_image.add_argument(
            "--name",
            "-n",
            default=None,
            help="Representation name in the campaign hierarchy",
        )
        parser_image.add_argument("--store", "-s", help="Store image in campaign", action="store_true")
        parser_image.add_argument(
            "--thumbnail",
            nargs=2,
            default=None,
            type=int,
            metavar=("x", "y"),
            help="Store a resized image with resolution of x-by-y and refer to original",
        )

        # parser for the "scalar-field" command
        parser_scalar_field = argparse.ArgumentParser(
            prog=f"{prog} <archive> scalar-field",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add a rank-2 scalar field to the archive. NumPy .npy inputs infer shape and
dtype automatically unless overridden. Raw byte inputs require --shape and
--dtype so that the payload can be interpreted unambiguously.
""",
        )
        parsers["scalar-field"] = parser_scalar_field
        parser_scalar_field.add_argument("file", help="raw scalar field file or NumPy .npy file")
        parser_scalar_field.add_argument(
            "--name",
            "-n",
            default=None,
            help="Representation name in the campaign hierarchy",
        )
        parser_scalar_field.add_argument(
            "--shape",
            nargs=2,
            default=None,
            type=int,
            metavar=("height", "width"),
            help="Scalar field shape. Required for raw files; validates .npy array shape when supplied.",
        )
        parser_scalar_field.add_argument(
            "--dtype",
            default=None,
            help="NumPy dtype for the scalar field. Required for raw files; converts .npy arrays when supplied.",
        )
        parser_scalar_field.add_argument(
            "--layout",
            default="row-major",
            help="Scalar field memory layout. Currently only row-major is supported.",
        )
        parser_scalar_field.add_argument(
            "--encoding",
            default="raw",
            help="Scalar field payload encoding. Currently only raw is supported.",
        )
        parser_scalar_field.add_argument(
            "--compression",
            default="none",
            help="Scalar field payload compression. Currently only none is supported.",
        )
        parser_scalar_field.add_argument(
            "--value-encoding",
            default=None,
            help="Scalar value representation. Currently only direct is supported.",
        )
        parser_scalar_field.add_argument(
            "--metadata-json",
            default=None,
            metavar="file",
            help="Optional JSON object with extra scalar field metadata.",
        )
        parser_scalar_field.add_argument(
            "--replica-name",
            default=None,
            help="Optional replica name to store in the archive.",
        )

        # parser for the "visualization-sequence" command
        parser_vis_sequence = argparse.ArgumentParser(
            prog=f"{prog} <archive> visualization-sequence",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add or replace a visualization sequence from a JSON manifest. The manifest
contains the same fields as the Python Manager.visualization_sequence() API:
name, vis_type, items, optional variables and source_files, plus optional
source_dataset, thumbnail_name, thumbnail_uuid, metadata, and replace.
""",
        )
        parsers["visualization-sequence"] = parser_vis_sequence
        parser_vis_sequence.add_argument("manifest", help="JSON visualization sequence manifest")
        parser_vis_sequence.add_argument(
            "--replace",
            help="Replace an existing visualization sequence with the same name",
            action="store_true",
        )

        # parser for the "video" command
        parser_video = argparse.ArgumentParser(
            prog=f"{prog} <archive> video",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Add a video and its physical-time visualization metadata from a JSON manifest.
The manifest contains the same fields as the Python Manager.video() API.
""",
        )
        parsers["video"] = parser_video
        parser_video.add_argument("manifest", help="JSON video manifest")
        parser_video.add_argument(
            "--replace",
            help="Replace an existing visualization sequence with the same name",
            action="store_true",
        )

        # parser for the "add-archival-storage" command
        parser_addarchive = argparse.ArgumentParser(
            prog=f"{prog} <archive>  add-archival-storage",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Record an archival storage of <system> type to the list of <host>/<directory>.
Attach a --note that contains specific information on how to access the archival storage.
The <host> is a short name used to identify hosts in the campaign. Use --longhostname
to record the full hostname.
If the archive is a TAR file, add the filename of the TAR file separately in <tarfilename>.
If the TAR file is on a remotely accessible system that allows reading chunks from it,
you can generate an index of the contained files, and the datasets in the campaign archive
will be pointing to specific offsets in the TAR file.
""",
        )
        parsers["add-archival-storage"] = parser_addarchive
        parser_addarchive.add_argument(
            "system",
            choices=["Kronos", "HPSS", "fs", "https", "S3"],
            help="Name of archival system of this location",
        )
        parser_addarchive.add_argument("host", help="Archival host's name", type=str)
        parser_addarchive.add_argument("directory", help="Archival host's directory", type=str)
        parser_addarchive.add_argument("tarfilename", nargs="?", help="TAR file in directory")
        parser_addarchive.add_argument("tarfileidx", nargs="?", help="Index for TAR file")
        parser_addarchive.add_argument("--longhostname", metavar="str", help="Optional long host name")
        parser_addarchive.add_argument("--note", metavar="fname", help="Optional notes file")

        # parser for the "archived-replica" command
        parser_archive = argparse.ArgumentParser(
            prog=f"{prog} <archive>  archived-replica",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Indicate that a dataset/replica is copied/moved to an archival storage.
A new replica is created, pointing to the archival host/directory.
If the replica's relative path under the archival directory is different
from the original replica's path, specify it with <newpath>.
--move will delete the original replica.
Use info -r to list replicas in the campaign archive (and also to find the
archival directory's id).
If there are more than one, conflicting, replicas then --repid must be used
to indicate which replica was archived.
If a directory has multiple archives (e.g. ./ and a TAR file), use --archiveid ID,
which is the second integer in the listing of directories under an archive directory
""",
        )
        parsers["archived-replica"] = parser_archive
        parser_archive.add_argument("name", help="Name of dataset", type=str)
        parser_archive.add_argument("dirid", help="Archival host's directory ID", type=int)
        parser_archive.add_argument(
            "--archiveid",
            help="Optional archive ID if there are more than one archives in the same directory",
            type=int,
        )
        parser_archive.add_argument(
            "--newpath",
            help="Replica's new relative path under archival directory",
            type=str,
            metavar="str",
        )
        parser_archive.add_argument("--replica", help="Replica ID", metavar="id", type=int, default=0)
        parser_archive.add_argument("--move", help="Delete original replica", action="store_true")

        # parser for the "time-series" command
        parser_timeseries = argparse.ArgumentParser(
            prog=f"{prog} <archive>  time-series",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Organize datasets into a time-series. Enumerate the datasets in the order
they should be presented. Subsequent calls with the same <name> will add
datasets to the list of existing datasets, unless --replace is given.
""",
        )
        parsers["time-series"] = parser_timeseries
        parser_timeseries.add_argument("name", help="Name of time series", type=str)
        parser_timeseries.add_argument("dataset", nargs="*", help="Datasets in order", type=str)
        parser_timeseries.add_argument("--replace", help="Overwrite existing time-series", action="store_true")
        parser_timeseries.add_argument(
            "--remove",
            help="Remove the series definition (not the datasets)",
            action="store_true",
        )

        # parser for the "upgrade" command
        parser_upgrade = argparse.ArgumentParser(
            prog=f"{prog} <archive>  upgrade",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            description="""
Upgrade an archive's format from its current version to the next available version.
New columns in the database will be filled with empty/null values.
One may need to run upgrade several times to reach the newest format.
""",
        )
        parsers["upgrade"] = parser_upgrade
        parsers["vacuum"] = argparse.ArgumentParser(
            prog=f"{prog} <archive> vacuum", description="Reclaim unused space and compact an existing archive."
        )
        parsers["remove-history"] = argparse.ArgumentParser(
            prog=f"{prog} <archive> remove-history",
            description="Remove history and disable merging permanently; confirms before removal and compaction.",
        )
        return parsers

    def remove_prev_args(self, command: str, args: argparse.Namespace):
        if command == "data":
            del args.name
            del args.files
        elif command == "text":
            del args.name
            del args.files
            del args.store
        elif command == "schema":
            del args.schema_file
        elif command == "image":
            del args.name
            del args.file
            del args.store
            del args.thumbnail
        elif command == "info":
            del args.show_deleted
            del args.show_checksum
            del args.list_replicas
            del args.list_files
            del args.images
        elif command == "tar":
            for field in (
                "file",
                "index",
                "include_patterns",
                "exclude_patterns",
                "host",
                "directory",
                "protocol",
                "no_vacuum",
            ):
                delattr(args, field)
        elif command == "delete":
            del args.name
            del args.uuid
            del args.replica
        elif command == "scalar-field":
            del args.file
            del args.name
            del args.shape
            del args.dtype
            del args.layout
            del args.encoding
            del args.compression
            del args.value_encoding
            del args.metadata_json
            del args.replica_name
        elif command == "visualization-sequence":
            del args.manifest
            del args.replace
        elif command == "video":
            del args.manifest
            del args.replace
        elif command == "add-archival-storage":
            del args.host
            del args.system
            del args.directory
            del args.tarfilename
            del args.tarfileidx
        elif command == "archived-replica":
            del args.name
            del args.dirid
            del args.archiveid
            del args.newpath
            del args.replica
            del args.move
        elif command == "time-series":
            del args.name
            del args.dataset
            del args.replace
            del args.remove
