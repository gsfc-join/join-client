"""Describe the output grid every source is regridded onto.

- `lis_grid(...)`: a LIS Lambert Conformal grid, from its WPS values.
- `grid_spec_from_lis_file(...)`: a LIS grid read from a LIS grid file, with
  the file's own cell centers.
- `projected_grid(...)`: a grid in any projection you choose (lat/lon,
  EASE-Grid, polar stereographic, …).

Each returns a grid spec to pass to `submit`.
"""

from typing import Tuple


def projected_grid(projection: str, bounds, shape) -> dict:
    """A grid of evenly spaced cells in any projection.

    Args:
        projection: An EPSG code or PROJ string, e.g. "EPSG:4326" or "EPSG:6933".
        bounds: `(left, bottom, right, top)` outer edges, in the projection's
            units (degrees for lat/lon).
        shape: `(rows, cols)`.

    Returns:
        The grid spec.
    """
    left, bottom, right, top = bounds
    rows, cols = shape
    return {"type": "projected", "projection": projection,
            "bounds": [left, bottom, right, top], "shape": [int(rows), int(cols)]}


def lis_grid(
    south_west_corner_lat: float,
    south_west_corner_lon: float,
    dx: float,
    dy: float,
    truelat1: float,
    truelat2: float,
    standard_lon: float,
    shape: Tuple[int, int],
) -> dict:
    """A LIS Lambert Conformal grid, from its WPS namelist values.

    Args:
        south_west_corner_lat: Latitude of the center of the south-west cell, in degrees.
        south_west_corner_lon: Longitude of the center of the south-west cell, in degrees.
        dx: Cell width, in km.
        dy: Cell height, in km.
        truelat1: The projection's first standard parallel, in degrees.
        truelat2: The projection's second standard parallel, in degrees.
        standard_lon: The projection's central meridian, in degrees.
        shape: `(rows, cols)`: rows south to north by columns west to east.

    Returns:
        The grid spec.
    """
    return {
        "type": "lis",
        "params": {
            "south_west_corner_lat": south_west_corner_lat,
            "south_west_corner_lon": south_west_corner_lon,
            "dx": dx,
            "dy": dy,
            "truelat1": truelat1,
            "truelat2": truelat2,
            "standard_lon": standard_lon,
            "shape": list(shape),
        },
    }


# The LIS grid file's global attributes, and the `lis_grid` argument each gives.
_LIS_FILE_ATTRS = {
    "SOUTH_WEST_CORNER_LAT": "south_west_corner_lat",
    "SOUTH_WEST_CORNER_LON": "south_west_corner_lon",
    "DX": "dx",
    "DY": "dy",
    "TRUELAT1": "truelat1",
    "TRUELAT2": "truelat2",
    "STANDARD_LON": "standard_lon",
}


def grid_spec_from_lis_file(path) -> dict:
    """A LIS grid, read from a LIS grid NetCDF file, with the file's own cell
    centers so outputs line up with LIS exactly.

    The cell centers are the file's `lat`/`lon`. The projection, extent and
    shape come from its `SOUTH_WEST_CORNER_LAT/LON`, `DX`, `DY`, `TRUELAT1/2`
    and `STANDARD_LON` attributes and the shape of `lat`. Needs the `grid` extra.

    For a cloud run on a file on this machine, `submit` uploads the file's
    cell centers the first time (the same grid is never uploaded twice). A
    local run reads the file whenever it needs cell centers, so it must stay
    where `path` points.

    Args:
        path: The file, a local path or URL.

    Returns:
        The grid spec.

    Raises:
        ValueError: If the file lacks any of those attributes, `lat` or `lon`.
    """
    try:
        import fsspec
        import xarray as xr
    except ImportError as exc:
        raise ImportError(
            "grid_spec_from_lis_file requires xarray, h5netcdf and fsspec — install with "
            '`pip install "join-client[grid]"`'
        ) from exc

    with fsspec.open(str(path), "rb") as f:
        with xr.open_dataset(f, engine="h5netcdf") as ds:
            missing = [k for k in _LIS_FILE_ATTRS if k not in ds.attrs]
            if missing:
                raise ValueError(f"{path} is missing required attributes: {missing}")
            no_coords = [v for v in ("lat", "lon") if v not in ds.variables]
            if no_coords:
                raise ValueError(f"{path} has no {' or '.join(no_coords)} variable for the cell centers")
            ny, nx = ds["lat"].shape[-2:]
            values = {arg: float(ds.attrs[attr]) for attr, arg in _LIS_FILE_ATTRS.items()}

    params = lis_grid(**values, shape=(int(ny), int(nx)))["params"]
    return {"type": "lis_file", "uri": str(path), "params": params}


#: Another name for `lis_grid`.
grid_spec_from_wps = lis_grid


# -- uploading a file's coordinates (cloud runs on "lis_file" grids) --------------------

def is_local_file_grid(spec: dict) -> bool:
    """A "lis_file" grid whose file is on this machine (not a URL the service can read)."""
    uri = str(spec.get("uri", ""))
    return spec.get("type") == "lis_file" and bool(uri) and "://" not in uri


def coordinates_id(lat, lon) -> str:
    """A grid's id: SHA-256 of its float32 lat/lon, rows south to north.

    The same as join_core.grids.lis_file.coordinates_id (a test checks they agree).
    """
    import hashlib

    import numpy as np

    lat, lon = np.asarray(lat, dtype=np.float32), np.asarray(lon, dtype=np.float32)
    if lat.ndim != 2 or lat.shape != lon.shape:
        raise ValueError(f"lat and lon must be 2-D and the same shape, got {lat.shape} and {lon.shape}")
    if lat[0].mean() > lat[-1].mean():
        lat, lon = lat[::-1], lon[::-1]
    digest = hashlib.sha256(b"join-grid-coordinates-v1")
    digest.update(np.asarray(lat.shape, dtype="<i8").tobytes())
    digest.update(np.ascontiguousarray(lat, dtype="<f4").tobytes())
    digest.update(np.ascontiguousarray(lon, dtype="<f4").tobytes())
    return digest.hexdigest()


def coordinates_file(path, dest) -> str:
    """Write just a LIS file's lat and lon to `dest` (compressed NetCDF); returns the grid's id."""
    import xarray as xr

    with xr.open_dataset(str(path), engine="h5netcdf") as ds:
        lat, lon = ds["lat"].values, ds["lon"].values
    dims = ("north_south", "east_west")
    xr.Dataset({"lat": (dims, lat.astype("float32")), "lon": (dims, lon.astype("float32"))}).to_netcdf(
        dest, engine="h5netcdf", encoding={v: {"zlib": True, "complevel": 4} for v in ("lat", "lon")})
    return coordinates_id(lat, lon)
