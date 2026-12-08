#!/usr/bin/env python3
"""Generate incremental downscaled MAX previews for a MesoSPIM dataset.

Each complete MAX tile is downscaled and written to its own PNG, then all
available tiles are placed on a per-channel grid canvas and written as an RGBA
composite PNG. Missing tiles are transparent. Both per-tile PNGs and composites
are overwritten as new MAX files arrive.

The early "is there work to do" check uses only the standard library so this
script is cheap to invoke from the monitor loop; numpy/tifffile/scikit-image are
imported only when generation is actually needed.
"""

import argparse
import glob
import os
import re
import sys
import time

TILE_CH_RE = re.compile(r"_Tile(\d+)_Ch([0-9]+[a-zA-Z]?)_")
TIFF_SUFFIXES = (".btf.tiff", ".ome.zarr.tif")


def parse_args():
    ap = argparse.ArgumentParser(
        description="Downscale MesoSPIM MAX tiles and build per-channel grid preview PNGs."
    )
    ap.add_argument("--path", required=True, help="Dataset directory containing MAX files")
    ap.add_argument("--file-type", choices=["btf", "ome.zarr"], required=True)
    ap.add_argument("--rows", type=int, required=True, help="Number of tile rows (tiles_y)")
    ap.add_argument("--cols", type=int, required=True, help="Number of tile cols (tiles_x)")
    ap.add_argument("--order", choices=["row-major", "col-major"], default="col-major")
    ap.add_argument("--stage-direction-y", type=int, choices=[1, -1], default=1)
    ap.add_argument("--stage-direction-x", type=int, choices=[1, -1], default=1)
    ap.add_argument("--outdir", default=None, help="Output directory (default: <path>/png_maxips)")
    ap.add_argument("--cache-dir", default=None, help="Raw downscaled cache dir (default: <outdir>/.cache)")
    ap.add_argument("--downscale", type=int, default=4)
    ap.add_argument("--complete-age", type=float, default=120.0,
                    help="Minimum file age in seconds before a MAX file is treated as complete")
    ap.add_argument("--dry-run", action="store_true", help="Report planned work without writing")
    return ap.parse_args()


def find_maxip_files(path, file_type):
    pattern = "MAX_*.ome.zarr.tif" if file_type == "ome.zarr" else "MAX_*.btf.tiff"
    return sorted(glob.glob(os.path.join(path, pattern)))


def maxip_stem(file_name):
    for suffix in TIFF_SUFFIXES:
        if file_name.endswith(suffix):
            return file_name[:-len(suffix)]
    return os.path.splitext(file_name)[0]


def tile_png_path(outdir, file_name, downscale):
    return os.path.join(outdir, f"{maxip_stem(file_name)}_down{downscale}.png")


def tile_cache_path(cache_dir, file_name, downscale):
    return os.path.join(cache_dir, f"{maxip_stem(file_name)}_down{downscale}.npy")


def composite_path(outdir, channel):
    return os.path.join(outdir, f"composite_Ch{channel}.png")


def mtime(path):
    try:
        return os.path.getmtime(path)
    except OSError:
        return None


def idx_to_rc(tile_idx, rows, cols, order):
    if order == "row-major":
        return tile_idx // cols, tile_idx % cols
    return tile_idx % rows, tile_idx // rows


def maybe_flip(arr, stage_direction_y, stage_direction_x):
    if stage_direction_y == -1 and stage_direction_x == -1:
        return arr[::-1, ::-1]
    if stage_direction_y == -1:
        return arr[::-1, :]
    if stage_direction_x == -1:
        return arr[:, ::-1]
    return arr


def atomic_save_png(skio, path, arr):
    tmp_path = path + ".tmp.png"
    skio.imsave(tmp_path, arr, check_contrast=False)
    os.replace(tmp_path, path)


def atomic_save_npy(np, path, arr):
    tmp_path = path + ".tmp.npy"
    np.save(tmp_path, arr)
    os.replace(tmp_path, path)


def collect_work(args):
    now = time.time()
    candidates = []
    for file_path in find_maxip_files(args.path, args.file_type):
        try:
            stat = os.stat(file_path)
        except OSError:
            continue
        if stat.st_size == 0:
            continue
        if now - stat.st_mtime < args.complete_age:
            continue
        file_name = os.path.basename(file_path)
        match = TILE_CH_RE.search(file_name)
        if not match:
            continue
        candidates.append({
            "path": file_path,
            "name": file_name,
            "tile": int(match.group(1)),
            "channel": match.group(2),
            "mtime": stat.st_mtime,
        })

    channels = {}
    for item in candidates:
        channels.setdefault(item["channel"], []).append(item)

    work_channels = []
    for channel, items in sorted(channels.items()):
        newest = max(item["mtime"] for item in items)
        comp = composite_path(args.outdir, channel)
        comp_mtime = mtime(comp)
        needs_work = comp_mtime is None or comp_mtime < newest
        for item in items:
            cache = tile_cache_path(args.cache_dir, item["name"], args.downscale)
            png = tile_png_path(args.outdir, item["name"], args.downscale)
            cache_mtime = mtime(cache)
            png_mtime = mtime(png)
            if cache_mtime is None or cache_mtime < item["mtime"]:
                needs_work = True
            if png_mtime is None or png_mtime < item["mtime"]:
                needs_work = True
        if needs_work:
            work_channels.append(channel)

    return channels, work_channels


def build_channel(np, tiff, resize, rescale_intensity, img_as_ubyte, skio, args, channel, items):
    cache_dir = args.cache_dir
    os.makedirs(cache_dir, exist_ok=True)
    os.makedirs(args.outdir, exist_ok=True)

    source_dtype = None
    tiles = []
    for item in items:
        cache = tile_cache_path(cache_dir, item["name"], args.downscale)
        cache_mtime = mtime(cache)
        if cache_mtime is None or cache_mtime < item["mtime"]:
            try:
                with tiff.TiffFile(item["path"]) as tf:
                    arr = tf.asarray()
                arr = np.squeeze(arr)
                if arr.ndim != 2:
                    print(f"[WARN] Expected 2D MAX image, got {arr.shape}: {item['path']}",
                          file=sys.stderr)
                    continue
                arr = maybe_flip(arr, args.stage_direction_y, args.stage_direction_x)
                target_h = max(1, arr.shape[0] // args.downscale)
                target_w = max(1, arr.shape[1] // args.downscale)
                small = resize(
                    arr,
                    (target_h, target_w),
                    order=1,
                    anti_aliasing=True,
                    preserve_range=True,
                )
                if np.issubdtype(arr.dtype, np.integer):
                    info = np.iinfo(arr.dtype)
                    small = np.clip(small, info.min, info.max).astype(arr.dtype)
                else:
                    small = small.astype(arr.dtype)
                atomic_save_npy(np, cache, small)
                source_dtype = arr.dtype
            except Exception as e:
                print(f"[WARN] Could not read MAX image {item['path']}: {e}", file=sys.stderr)
                continue
        try:
            small = np.load(cache)
        except (OSError, ValueError) as e:
            print(f"[WARN] Could not load MAX cache {cache}: {e}", file=sys.stderr)
            continue
        if source_dtype is None:
            source_dtype = small.dtype
        tiles.append((item, small))

    if not tiles:
        print(f"Channel {channel}: no usable MAX tiles")
        return

    tile_h, tile_w = tiles[0][1].shape
    canvas_h = args.rows * tile_h
    canvas_w = args.cols * tile_w
    canvas = np.zeros((canvas_h, canvas_w), dtype=source_dtype)
    mask = np.zeros((canvas_h, canvas_w), dtype=bool)

    placed = 0
    for item, small in tiles:
        if small.shape != (tile_h, tile_w):
            print(f"[WARN] Tile shape mismatch, skipping {item['path']}: {small.shape}", file=sys.stderr)
            continue
        r, c = idx_to_rc(item["tile"], args.rows, args.cols, args.order)
        if r < 0 or r >= args.rows or c < 0 or c >= args.cols:
            print(f"[WARN] Tile index outside grid, skipping {item['path']}", file=sys.stderr)
            continue
        r0, r1 = r * tile_h, (r + 1) * tile_h
        c0, c1 = c * tile_w, (c + 1) * tile_w
        canvas[r0:r1, c0:c1] = small
        mask[r0:r1, c0:c1] = True
        placed += 1

    values = canvas[mask]
    if values.size == 0:
        print(f"Channel {channel}: no placed tiles")
        return
    if values.size > 5_000_000:
        step = values.size // 5_000_000
        values = values[::step]
    p1, p99 = np.percentile(values, (1, 99))
    if p1 == p99:
        p1, p99 = values.min(), values.max()
    if p1 == p99:
        p99 = p1 + 1

    def stretch(arr):
        out = rescale_intensity(arr, in_range=(p1, p99), out_range=(0, 1))
        return img_as_ubyte(out)

    for item, small in tiles:
        atomic_save_png(skio, tile_png_path(args.outdir, item["name"], args.downscale), stretch(small))

    canvas_png = stretch(canvas)
    rgba = np.zeros((canvas_h, canvas_w, 4), dtype=np.uint8)
    rgba[..., :3] = canvas_png[..., None]
    rgba[..., 3] = np.where(mask, 255, 0)
    atomic_save_png(skio, composite_path(args.outdir, channel), rgba)
    print(f"Channel {channel}: placed {placed}/{args.rows * args.cols} tiles -> "
          f"{composite_path(args.outdir, channel)}")


def main():
    args = parse_args()
    if args.outdir is None:
        args.outdir = os.path.join(args.path, "png_maxips")
    if args.cache_dir is None:
        args.cache_dir = os.path.join(args.outdir, ".cache")

    channels, work_channels = collect_work(args)
    if not work_channels:
        print("MAX previews are up to date.")
        return
    if args.dry_run:
        total = sum(len(channels[ch]) for ch in work_channels)
        print(f"Would update channels {', '.join(work_channels)} ({total} tiles).")
        return

    import numpy as np
    import tifffile as tiff
    from skimage import io as skio
    from skimage.exposure import rescale_intensity
    from skimage.transform import resize
    from skimage.util import img_as_ubyte

    for channel in work_channels:
        build_channel(np, tiff, resize, rescale_intensity, img_as_ubyte, skio,
                      args, channel, channels[channel])


if __name__ == "__main__":
    main()
