import csv
import json
import logging
import os
import re
import subprocess
import sqlite3
import time
from datetime import datetime
from glob import glob

from .dataset import Dataset
from .settings import *
from .utils import backup_zarr_v2_metadata_to_zip

log = logging.getLogger(__name__)


class MesoSPIMDataset(Dataset):
    file_type = "btf"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.refractive_index = None
        if os.path.exists(self.path_on_fast_store):
            self.path = self.path_on_fast_store
        elif self.path_on_hive and os.path.exists(self.path_on_hive):
            self.path = self.path_on_hive
        else:
            self.path = self.path_on_fast_store.replace('/CBI_FastStore', '/h20')

        metadata_files = self.metadata_files
        if metadata_files:
            with open(metadata_files[0], 'r') as f:
                lines = f.readlines()

            xy = [l for l in lines if "[Pixelsize in um]" in l]
            if xy:
                xy_res = re.findall(r"\d+(?:\.\d+)?", xy[0])[0]
                self.resolution_xy = int(float(xy_res))

            z = [l for l in lines if "[z_stepsize]" in l]
            if z:
                z_res = re.findall(r"-?\d+(?:\.\d+)?", z[0])[0]
                self.resolution_z = int(float(z_res))

            ri = [l for l in lines if "[ETL CFG File]" in l]
            if ri:
                ri_value = re.findall(r"_?RI_?([0-9]*\.[0-9]+)_?", ri[0])
                if ri_value:
                    self.refractive_index = float(ri_value[0])

            instrument = [l for l in lines if "[instrument_id]" in l]
            if instrument:
                instrument_id_match = re.search(r"\[instrument_id\]\s*(.+)", instrument[0])
                if instrument_id_match:
                    self.instrument_id = instrument_id_match.group(1).strip()

        channels = self.get_total_MesoSPIM_colors_from_file_list()
        if channels:
            self.channels = channels

        tiles_total = self.get_total_MesoSPIM_tiles()
        if tiles_total:
            self.tiles_total = tiles_total

    def _specific_setup(self, **kwargs):
        con = sqlite3.connect(DB_LOCATION)
        cur = con.cursor()
        res = cur.execute(
            f'UPDATE dataset SET modality = "mesospim" WHERE id={self.db_id}'
        )
        con.commit()
        con.close()

        if self.channels or self.tiles_total:
            # update database record
            con = sqlite3.connect(DB_LOCATION)
            cur = con.cursor()
            res = cur.execute(
                f'UPDATE dataset SET channels = "{self.channels}", tiles_total = "{self.tiles_total}" WHERE id={self.db_id}'
            )
            con.commit()
            con.close()
            # log.info(f"Channels: {self.channels}, Tiles: {self.tiles_total}")

        self.ensure_grid_size()

        if self.instrument_id:
            con = sqlite3.connect(DB_LOCATION)
            cur = con.cursor()
            res = cur.execute(
                f'UPDATE dataset SET instrument_id = "{self.instrument_id}" WHERE id={self.db_id}'
            )
            con.commit()
            con.close()
            # log.info(f"Instrument id {self.instrument_id}")
        # log.info(f"Refractive index {self.refractive_index}")
        # log.info(f"Resolution (XY) {self.resolution_xy}, resolution (Z) {self.resolution_z}")

    def check_imaging_progress(self):
        self.update_maxip_previews()
        if self.tiles_total:
            files = self.tile_files
            tiles_imaged = len(files)
            tile_sizes = [os.path.getsize(x) for x in files]
            if tiles_imaged >= self.tiles_total:  # all tiles are there
                if len(set(tile_sizes)) == 1:  # all tiles are the same size -> imaging finished
                    self.mark_imaging_finished()
                    log.info(f"Updated imaging status to finished for {self.path_on_fast_store}")
                    self.send_message('imaging_finished')
                    self.start_processing()
                    self.update_processing_status('in_progress')
                    log.info(f"Updated processing status to in_progress for {self.path_on_fast_store}")
                    self.send_message('processing_started')
                    self.stitch_maxips()
            else:  # not all tiles are there
                tiles_imaged_prev = self.tiles_finished
                smallest_file_size = min(tile_sizes)
                if tiles_imaged != tiles_imaged_prev:  # number of tiles has changed -> has progress
                    self.update_db_field('tiles_finished', tiles_imaged)
                    self.tiles_finished = tiles_imaged
                    self.mark_imaging_resumed()
                    log.info(f"Updated imaging status to in_progress for {self.path_on_fast_store}")
                else:  # number of tiles hasn't changed
                    imaging_summary = json.loads(self.imaging_summary) if self.imaging_summary else {}
                    smallest_file_size_prev = imaging_summary.get('smallest_file_size', 0)
                    if smallest_file_size_prev != smallest_file_size:  # smallest file has changed -> has progress
                        imaging_summary['smallest_file_size'] = smallest_file_size
                        imaging_summary_str = json.dumps(imaging_summary)
                        # self.update_db_field('imaging_summary', imaging_summary_str)
                        con = sqlite3.connect(DB_LOCATION)
                        cur = con.cursor()
                        res = cur.execute(f"UPDATE dataset SET imaging_summary = '{imaging_summary_str}' WHERE id={self.db_id}")
                        con.commit()
                        con.close()
                        self.imaging_summary = imaging_summary_str
                        self.mark_imaging_resumed()
                        log.info(f"Updated imaging status to in_progress for {self.path_on_fast_store}")
                    else:  # has no progress
                        if self.imaging_no_progress_time:  # already had no progress during the last check
                            progress_stopped_at = datetime.strptime(self.imaging_no_progress_time, DATETIME_FORMAT)
                            if (datetime.now() - progress_stopped_at).total_seconds() > PROGRESS_TIMEOUT:
                                if self.imaging_status != "needs_attention":
                                    self.mark_imaging_paused()
                                    log.info(f"Updated imaging status to paused for {self.path_on_fast_store}")
                                    self.send_message('imaging_paused')
                        else:
                            self.mark_no_imaging_progress()

    @property
    def tile_name_pattern(self):
        return r'_Tile(\d+)_Ch([0-9]+[a-zA-Z]?)_'

    @property
    def tile_files(self):
        if not os.path.exists(self.path_on_fast_store):
            return []

        tile_entries = []
        for entry_name in os.listdir(self.path_on_fast_store):
            entry_path = os.path.join(self.path_on_fast_store, entry_name)
            if not re.search(self.tile_name_pattern, entry_name):
                continue
            if self.file_type == "btf" and os.path.isfile(entry_path) and entry_name.endswith('.btf'):
                tile_entries.append(entry_path)
        return sorted(tile_entries)

    @property
    def metadata_files(self):
        metadata_patterns = [
            os.path.join(self.path_on_fast_store, '*_meta.txt'),
            os.path.join(os.path.dirname(self.path_on_fast_store), f'{self.name}_*_meta.txt'),
        ]

        metadata_files = []
        for pattern in metadata_patterns:
            metadata_files.extend(glob(pattern))

        metadata_files = [x for x in metadata_files if re.search(self.tile_name_pattern, os.path.basename(x))]
        return sorted(set(metadata_files))

    def get_total_MesoSPIM_tiles(self):
        return len(self.tile_files) or None

    def get_total_MesoSPIM_colors_from_file_list(self):
        channel_matches = []
        for tile_file in self.tile_files:
            match = re.search(self.tile_name_pattern, os.path.basename(tile_file))
            if match:
                channel_matches.append(match.group(2))
        return len(set(channel_matches)) or None

    def start_processing(self):
        """
        /CBI_FastStore/cbiPythonTools/mesospim_utils/mesospim_utils/rl.py convert-ims-dir-mesospim-tiles <path_on_fast_store> --res 5 1 1
        """
        # cmd = [
        #     '/CBI_FastStore/cbiPythonTools/mesospim_utils/mesospim_utils/rl.py',
        #     'convert-ims-dir-mesospim-tiles',
        #     self.path,
        #     '--res',
        #     str(self.resolution_z),
        #     str(self.resolution_xy),
        #     str(self.resolution_xy)
        # ]
        log.info(f"Queuing processing for {self.path_on_fast_store}")
        # cmd = [
        #     '/h20/home/lab/miniconda3/envs/mesospim_utils/bin/python',
        #     '/h20/home/lab/src/mesospim_utils/mesospim_utils/automated.py',
        #     'automated-method-slurm',
        #     self.path if ' ' not in self.path else f'"{self.path}"'
        # ]
        cmd = [
            '/h20/home/lab/miniconda3/envs/mesospim_dev/bin/python',
            '/h20/home/lab/src/mesospim_utils_v0.1/mesospim_utils/automated.py',
            # '/h20/home/lab/src/mesospim_utils_zarr/mesospim_utils/mesospim_utils/automated.py',
            'automated-method-slurm',
            self.path if ' ' not in self.path else f'"{self.path}"',
            '--final-file-type', 'ims'
        ]
        subprocess.run(cmd)

    @property
    def is_mesospim2(self):
        # normalize like machine_id_for() so "mesoSPIM 2" and "mesospim2" both match
        if not self.instrument_id:
            return False
        normalized = re.sub(r"[^a-z0-9]", "", str(self.instrument_id).lower())
        return normalized == 'mesospim2'

    def start_secondary_processing(self):
        # launched once per dataset after the move to Hive, on the Hive copy
        log.info(f"Queuing secondary processing for {self.path_on_fast_store}")
        path = self.path_on_hive if self.path_on_hive and os.path.exists(self.path_on_hive) else self.path
        cmd = [
            MESOSPIM_SECONDARY_PYTHON,
            MESOSPIM_SECONDARY_SCRIPT,
            'automated-method-slurm',
            path if ' ' not in path else f'"{path}"',
            '--final-file-type', 'ims',
            '--basicpy',
            '--gain-correction'
        ]
        subprocess.run(cmd)

    def check_tile_ims_files(self):
        from imaris_ims_file_reader import ims
        all_good = True
        ims_files = sorted(glob(os.path.join(self.path_on_fast_store, 'ims_files', '*Tile*_Ch*_Sh*.ims')))
        for ims_file in ims_files:
            try:
                # try to open imaris file
                ims_file_obj = ims(ims_file)
            except Exception as e:
                log.error(f"ERROR opening imaris file: {e}")
                self.send_message("broken_ims_file")
                all_good = False
        return all_good

    def check_auto_stitch(self):
        if self.refractive_index:
            imaris_folder = os.path.join(self.path_on_fast_store, 'decon', 'ims_files')
        else:
            imaris_folder = os.path.join(self.path_on_fast_store, 'ims_files')
        json_files = glob(os.path.join(imaris_folder, '*.json'))
        if len(json_files):
            stitching_json_file_name = os.path.basename(json_files[0])
            stitching_json_file_error = os.path.join(MESOSPIM_AUTO_STITCH_FOLDER, 'error', stitching_json_file_name)
            if os.path.exists(stitching_json_file_error):
                processing_summary = self.get_processing_summary()
                value_from_db = processing_summary.get('stitching', {})
                if value_from_db:
                    already_in_error_folder = value_from_db.get('already_in_error_folder')
                    if not already_in_error_folder:
                        self.send_message('stitching_error')
                        value_from_db.update({'stitching': {'already_in_error_folder': True}})
                        self.update_processing_summary(value_from_db)
                else:
                    self.send_message('stitching_error')
                    value_from_db.update({'stitching': {'already_in_error_folder': True}})
                    self.update_processing_summary(value_from_db)
            else:
                processing_summary = self.get_processing_summary()
                value_from_db = processing_summary.get('stitching')
                if value_from_db:
                    already_in_error_folder = value_from_db.get('already_in_error_folder')
                    if already_in_error_folder:
                        value_from_db.update({'stitching': {'already_in_error_folder': False}})
                        self.update_processing_summary(value_from_db)

    @property
    def full_path_to_imaris_file(self):
        ims_file = None
        if self.refractive_index:
            imaris_folder = os.path.join(self.path_on_fast_store, 'decon', 'ims_files')
        else:
            imaris_folder = os.path.join(self.path_on_fast_store, 'ims_files')
        candidates = glob(os.path.join(imaris_folder, "*.ontage.ims"))
        if len(candidates):
            ims_file = candidates[0]
        return ims_file

    @property
    def grid_size(self):
        if self.tiles_y and self.tiles_x:
            return int(self.tiles_y), int(self.tiles_x)
        return self._grid_size_from_metadata()

    def _grid_size_from_metadata(self):
        rows = None
        columns = None

        metadata_files = self.metadata_files
        if len(metadata_files):
            first_channel = re.findall(r"_Ch([0-9]+[a-zA-Z]?)_", os.path.basename(metadata_files[0]))
            if len(first_channel):
                first_channel = first_channel[0]
                first_channel_metadata_files = [x for x in metadata_files if f'_Ch{first_channel}_' in os.path.basename(x)]
                x_positions = []
                y_positions = []
                for file in first_channel_metadata_files:
                    with open(file, 'r') as f:
                        lines = f.readlines()
                    x = [l for l in lines if "[x_pos]" in l]
                    y = [l for l in lines if "[y_pos]" in l]
                    if not x or not y:
                        continue
                    x_pos = re.findall(r"-?\d+(?:\.\d+)?", x[0])[0]
                    y_pos = re.findall(r"-?\d+(?:\.\d+)?", y[0])[0]
                    x_positions.append(float(x_pos))
                    y_positions.append(float(y_pos))
                # Extract unique x_pos and y_pos values
                x_positions = set(x_positions)
                y_positions = set(y_positions)
                # Calculate the grid size
                rows = len(y_positions)
                columns = len(x_positions)
        return rows, columns

    def _grid_size_from_acq_table(self):
        """Grid size from the planned acquisition table, which is written at
        acquisition start (before all tile metadata files exist)."""
        acq_table_path = os.path.join(self.path_on_fast_store, 'acq_table.csv')
        if not os.path.isfile(acq_table_path):
            return None, None
        try:
            with open(acq_table_path, 'r', newline='') as f:
                acquisitions = list(csv.DictReader(f))
        except (OSError, csv.Error) as e:
            log.warning(f"Could not read acq_table.csv for {self.path_on_fast_store}: {e}")
            return None, None

        def positions_from(rows):
            x_positions = set()
            y_positions = set()
            for row in rows:
                try:
                    x_positions.add(float(row['x_pos']))
                    y_positions.add(float(row['y_pos']))
                except (KeyError, TypeError, ValueError):
                    continue
            return x_positions, y_positions

        max_rows = [r for r in acquisitions if str(r.get('processing', '')).strip().upper() == 'MAX']
        x_positions, y_positions = positions_from(max_rows)
        if not x_positions or not y_positions:
            x_positions, y_positions = positions_from(acquisitions)
        if not x_positions or not y_positions:
            return None, None
        return len(y_positions), len(x_positions)

    def _max_maxip_tile_index(self):
        max_tile_index = None
        for file_path in self.maxip_files:
            match = re.search(self.tile_name_pattern, os.path.basename(file_path))
            if match:
                tile_index = int(match.group(1))
                max_tile_index = tile_index if max_tile_index is None else max(max_tile_index, tile_index)
        return max_tile_index

    def _planned_grid_size(self):
        rows, cols = self._grid_size_from_acq_table()
        max_tile_index = self._max_maxip_tile_index()
        if rows and cols and (max_tile_index is None or rows * cols >= max_tile_index + 1):
            return rows, cols
        return self._grid_size_from_metadata()

    def ensure_grid_size(self):
        if self.tiles_x and self.tiles_y:
            return
        rows, cols = self._planned_grid_size()
        if not rows or not cols:
            return
        con = sqlite3.connect(DB_LOCATION)
        cur = con.cursor()
        cur.execute(
            f'UPDATE dataset SET tiles_x = {int(cols)}, tiles_y = {int(rows)} WHERE id={self.db_id}'
        )
        con.commit()
        con.close()
        self.tiles_x = int(cols)
        self.tiles_y = int(rows)
        log.info(f"Grid size (tiles_x x tiles_y): {self.tiles_x} x {self.tiles_y}")

    @property
    def maxip_pattern(self):
        if self.file_type == "ome.zarr":
            return os.path.join(self.path_on_fast_store, 'MAX_*.ome.zarr.tif')
        return os.path.join(self.path_on_fast_store, 'MAX_*.btf.tiff')

    @property
    def maxip_files(self):
        if not os.path.exists(self.path_on_fast_store):
            return []
        return sorted(glob(self.maxip_pattern))

    @property
    def png_maxips_dir(self):
        return os.path.join(self.path_on_fast_store, MESOSPIM_MAXIP_PREVIEW_DIRNAME)

    @property
    def preview_state_path(self):
        return os.path.join(self.png_maxips_dir, '.preview_state.json')

    def _load_preview_state(self):
        try:
            with open(self.preview_state_path, 'r') as f:
                state = json.load(f)
            if isinstance(state, dict):
                return state
        except (OSError, ValueError):
            pass
        return {}

    def _save_preview_state(self, state):
        try:
            os.makedirs(self.png_maxips_dir, exist_ok=True)
            tmp_path = self.preview_state_path + '.tmp'
            with open(tmp_path, 'w') as f:
                json.dump(state, f)
            os.replace(tmp_path, self.preview_state_path)
        except OSError as e:
            log.warning(f"Could not save MAX preview state for {self.path_on_fast_store}: {e}")

    def update_maxip_previews(self):
        """Generate per-tile MAX PNGs and per-channel grid composites while
        imaging is in progress, and warn about persistently zero-size MAX files."""
        if not os.path.isdir(self.path_on_fast_store):
            return
        self.ensure_grid_size()
        maxip_files = self.maxip_files
        if not maxip_files:
            return

        now = time.time()
        state = self._load_preview_state()
        zero_warned = state.get('zero_warned')
        if not isinstance(zero_warned, dict):
            zero_warned = {}
        state_changed = False
        complete_files = []

        for file_path in maxip_files:
            file_name = os.path.basename(file_path)
            try:
                stat = os.stat(file_path)
            except OSError:
                continue
            if stat.st_size == 0:
                if (now - stat.st_mtime >= MESOSPIM_MAXIP_COMPLETE_AGE_SECONDS
                        and not zero_warned.get(file_name)):
                    self.send_message('zero_size_maxip', detail=file_name)
                    zero_warned[file_name] = True
                    state_changed = True
                continue
            if file_name in zero_warned:
                del zero_warned[file_name]
                state_changed = True
            if now - stat.st_mtime >= MESOSPIM_MAXIP_COMPLETE_AGE_SECONDS:
                complete_files.append(file_path)

        if state_changed:
            state['zero_warned'] = zero_warned
            self._save_preview_state(state)

        if not complete_files:
            return

        rows, cols = self.grid_size
        if not rows or not cols:
            log.warning(f"Cannot determine grid size for MAX previews: {self.path_on_fast_store}")
            return

        script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'preview_maxips.py')
        cmd = [
            MESOSPIM_MAXIP_PREVIEW_PYTHON,
            script_path,
            '--path', self.path_on_fast_store,
            '--file-type', self.file_type,
            '--rows', str(rows),
            '--cols', str(cols),
            '--order', 'col-major',
            '--stage-direction-y', '1',
            '--stage-direction-x', '1',
            '--outdir', self.png_maxips_dir,
            '--downscale', str(MESOSPIM_MAXIP_PREVIEW_DOWNSCALE),
            '--complete-age', str(MESOSPIM_MAXIP_COMPLETE_AGE_SECONDS),
        ]
        try:
            result = subprocess.run(cmd, capture_output=True, text=True)
        except OSError as e:
            log.error(f"ERROR launching MAX preview generation for {self.path_on_fast_store}: {e}")
            return
        if result.stdout.strip():
            log.info(result.stdout.strip())
        if result.returncode != 0:
            log.error(f"MAX preview generation failed for {self.path_on_fast_store} "
                      f"(rc={result.returncode}): {result.stderr.strip()}")

    def stitch_maxips(self):
        from pathlib import Path
        rows, cols = self.grid_size
        script_folder = Path(__file__).parent
        cmd = [
            '/h20/home/lab/miniconda3/envs/peace/bin/python',
            str(script_folder / 'validate_tiles.py'),
            f'{self.path}/MAX_*.ome.zarr.tif' if self.file_type == "ome.zarr" else f'{self.path}/MAX_*.btf.tiff',
            '--rows', str(rows),
            '--cols', str(cols),
            '--order', 'col-major',
            '--stage-direction-y', '1',
            '--stage-direction-x', '1',
            '--outdir', f'{self.path}/stitched_maxips'
        ]
        import subprocess
        subprocess.run(cmd)




class MesoSPIMZarrDataset(MesoSPIMDataset):
    file_type = "ome.zarr"

    def _specific_setup(self, **kwargs):
        super()._specific_setup(**kwargs)

    def check_imaging_progress(self):
        self.update_maxip_previews()
        xml_file_pattern = "*.ome.zarr.xml"
        xml_files = sorted(glob(os.path.join(self.path_on_fast_store, xml_file_pattern)))
        if len(xml_files):
            self.mark_imaging_finished()
            log.info(f"Updated imaging status to finished for {self.path_on_fast_store}")
            self.send_message('imaging_finished')
            backup_zarr_v2_metadata_to_zip(xml_files[0].replace('.xml', ''))
            self.create_mosaic_manifest()
            self.start_processing()
            self.update_processing_status('in_progress')
            log.info(f"Updated processing status to in_progress for {self.path_on_fast_store}")
            self.send_message('processing_started')
            self.stitch_maxips()

    def create_mosaic_manifest(self):
        """Write a mesospim-virtual-zarr manifest (channels format) into the
        dataset root once imaging finishes. Never overwrites an existing file."""
        try:
            manifest_path = os.path.join(self.path_on_fast_store, MESOSPIM_MOSAIC_MANIFEST_FILENAME)
            if os.path.exists(manifest_path):
                log.info(f"Mosaic manifest already exists, not overwriting: {manifest_path}")
                return
            channel_groups = self._mosaic_channel_groups()
            if not channel_groups:
                log.info(f"No zarr tile groups for mosaic manifest: {self.path_on_fast_store}")
                return
            rows, cols, overlap = self._mosaic_grid()
            if not rows or not cols:
                log.info(f"Could not determine mosaic grid size: {self.path_on_fast_store}")
                return
            channel_entries = []
            for token, tiles in channel_groups:
                if len(tiles) != rows * cols:
                    log.info(f"Skipping mosaic manifest, Ch{token} has {len(tiles)} tiles "
                             f"but grid is {rows}x{cols}: {self.path_on_fast_store}")
                    return
                entry = {"name": f"Ch{token}", "tiles": tiles}
                number = re.findall(r"\d+", token)
                color = MOSAIC_CHANNEL_COLORS.get(number[0]) if number else None
                if color:
                    entry["color"] = color
                channel_entries.append(entry)
            dataset_name = os.path.basename(os.path.normpath(self.path_on_fast_store))
            payload = {
                "channels": channel_entries,
                "rows": rows,
                "cols": cols,
                "overlap_yx": [round(overlap[0], 3), round(overlap[1], 3)],
                "chunk_shape_zyx": [32, 256, 256],
                "blend": "feather",
                "row_direction": 1,
                "col_direction": 1,
                "gzip_level": 0,
                "cache_chunks": 8,
                "max_concurrent_chunks": 4,
                "name": f"{dataset_name} virtual mosaic",
                "mount_path": "stitched.ome.zarr",
            }
            with open(manifest_path, "w") as f:
                json.dump(payload, f, indent=2)
            log.info(f"Wrote mosaic manifest {manifest_path}")
        except Exception as e:
            log.error(f"ERROR writing mosaic manifest for {self.path_on_fast_store}: {e}")

    def _mosaic_channel_groups(self):
        """Relative tile paths grouped by channel token, each list sorted by tile
        number (col-major convention: tile_index = col * rows + row)."""
        groups = {}
        for tile_path in self.tile_files:
            match = re.search(self.tile_name_pattern, os.path.basename(tile_path))
            if not match:
                continue
            rel = os.path.relpath(tile_path, self.path_on_fast_store)
            groups.setdefault(match.group(2), []).append((int(match.group(1)), rel))
        return [(token, [rel for _, rel in sorted(tiles)])
                for token, tiles in sorted(groups.items())]

    def _mosaic_grid(self):
        """(rows, cols, overlap_yx) from the stage metadata of the first channel."""
        rows, cols = self.grid_size
        overlap = [MOSAIC_DEFAULT_OVERLAP[0], MOSAIC_DEFAULT_OVERLAP[1]]
        metadata_files = self.metadata_files
        if not metadata_files:
            return rows, cols, overlap
        first_channel = re.findall(r"_Ch([0-9]+[a-zA-Z]?)_", os.path.basename(metadata_files[0]))
        if not first_channel:
            return rows, cols, overlap
        channel_metas = [x for x in metadata_files if f"_Ch{first_channel[0]}_" in os.path.basename(x)]
        x_positions = []
        y_positions = []
        pixelsize = x_pixels = y_pixels = None
        for file in channel_metas:
            with open(file, "r") as f:
                lines = f.readlines()
            x = [l for l in lines if "[x_pos]" in l]
            y = [l for l in lines if "[y_pos]" in l]
            if x and y:
                x_positions.append(float(re.findall(r"-?\d+(?:\.\d+)?", x[0])[0]))
                y_positions.append(float(re.findall(r"-?\d+(?:\.\d+)?", y[0])[0]))
            if pixelsize is None:
                xy = [l for l in lines if "[Pixelsize in um]" in l]
                xp = [l for l in lines if "[x_pixels]" in l]
                yp = [l for l in lines if "[y_pixels]" in l]
                if xy and xp and yp:
                    pixelsize = float(re.findall(r"\d+(?:\.\d+)?", xy[0])[0])
                    x_pixels = float(re.findall(r"\d+", xp[0])[0])
                    y_pixels = float(re.findall(r"\d+", yp[0])[0])
        if not (pixelsize and x_pixels and y_pixels):
            return rows, cols, overlap
        step_y = self._median_stage_step(y_positions)
        step_x = self._median_stage_step(x_positions)
        if step_y:
            overlap[0] = min(max(1.0 - step_y / (pixelsize * y_pixels), 0.0), 0.99)
        if step_x:
            overlap[1] = min(max(1.0 - step_x / (pixelsize * x_pixels), 0.0), 0.99)
        return rows, cols, overlap

    @staticmethod
    def _median_stage_step(positions):
        """Median positive gap between unique stage positions (um), or None."""
        unique = sorted(set(positions))
        if len(unique) < 2:
            return None
        diffs = sorted(b - a for a, b in zip(unique, unique[1:]) if b > a)
        if not diffs:
            return None
        mid = len(diffs) // 2
        return diffs[mid] if len(diffs) % 2 else (diffs[mid - 1] + diffs[mid]) / 2.0

    def start_processing(self):
        log.info(f"Queuing processing for {self.path_on_fast_store}")
        cmd = [
            # '/h20/home/lab/miniconda3/envs/mesospim_dev/bin/python',
            '/h20/home/lab/miniconda3/bin/uv', 'run', '--project', '/h20/home/lab/src/mesospim_utils_zarrv3/mesospim_utils', 'python', '-u',
            # '/h20/home/lab/src/mesospim_utils_v0.1/mesospim_utils/automated.py',
            "/h20/home/lab/src/mesospim_utils_zarrv3/mesospim_utils/mesospim_utils/automated.py",
            'automated-method-slurm',
            self.path if ' ' not in self.path else f'"{self.path}"',
            '--final-file-type', 'ims'
        ]
        subprocess.run(cmd)

    def clean_up_before_moving(self):
        if self.refractive_index:  # decon will be done
            decon_folder = os.path.join(self.path_on_fast_store, 'decon')
            if os.path.exists(decon_folder):
                h5_files = glob(os.path.join(decon_folder, "*.h5"))
                ome_zarr_dirs = glob(os.path.join(decon_folder, "*.ome.zarr"))
                if self.is_mesospim2:
                    # keep decon tile collections so the post-move MesoSPIM 2 secondary
                    # run (--basicpy --gain-correction) finds decon output on the Hive;
                    # only the fused montage is re-created downstream, so it can be cleaned
                    kept_tiles = [d for d in ome_zarr_dirs if not os.path.basename(d).endswith('_montage.ome.zarr')]
                    if kept_tiles:
                        log.info(f"Keeping decon tile output for MesoSPIM 2 secondary processing: {self.path_on_fast_store}")
                    ome_zarr_dirs = [d for d in ome_zarr_dirs if os.path.basename(d).endswith('_montage.ome.zarr')]
                if len(h5_files) or len(ome_zarr_dirs):
                    import shutil
                    for f in h5_files:
                        trash_path = self.target_cleanup_path_in_trash(f)
                        if not trash_path:
                            continue
                        os.makedirs(os.path.dirname(trash_path), exist_ok=True)
                        shutil.move(f, trash_path)
                        self.touch_faststore_trash_marker()
                    for f in ome_zarr_dirs:
                        trash_path = self.target_cleanup_path_in_trash(f)
                        if not trash_path:
                            continue
                        os.makedirs(os.path.dirname(trash_path), exist_ok=True)
                        shutil.move(f, trash_path)
                        self.touch_faststore_trash_marker()

    @property
    def final_imaris_search_dir(self):
        if self.refractive_index:
            return os.path.join(self.path_on_fast_store, 'decon')
        return self.path_on_fast_store

    @property
    def full_path_to_imaris_file(self):
        candidates = sorted(glob(os.path.join(self.final_imaris_search_dir, '*.ims')))
        if len(candidates):
            return candidates[0]
        return None

    @property
    def tile_files(self):
        if not os.path.exists(self.path_on_fast_store):
            return []

        tile_entries = []
        for entry_name in os.listdir(self.path_on_fast_store):
            entry_path = os.path.join(self.path_on_fast_store, entry_name)
            if self.file_type == "ome.zarr" and os.path.isdir(entry_path) and entry_name.endswith('.ome.zarr'):
                for subentry_name in os.listdir(entry_path):
                    subentry_path = os.path.join(entry_path, subentry_name)
                    if not re.search(self.tile_name_pattern, subentry_name):
                        continue
                    if os.path.isdir(subentry_path) and subentry_name.endswith('.ome.zarr'):
                        tile_entries.append(subentry_path)
        return sorted(tile_entries)
