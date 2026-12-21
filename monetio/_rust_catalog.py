"""Source-specific file discovery for the Rust backend, using MONETIO catalog helpers."""


def resolve_files(source, options, storage_options, opener):
    dates = options.get("dates")
    if source == "igra2":
        from .readers.igra2 import IGRA2Reader

        sites = options.get("site")
        if not sites:
            raise ValueError("Must provide either 'files' or 'site'.")
        options.setdefault("add_metadata", True)
        return IGRA2Reader().build_urls(sites=sites, derived=options.get("derived", False))

    if source == "ghcnh":
        from .readers import ghcnh

        if dates is None:
            raise ValueError("Provide 'dates' with a station selection or explicit 'files'.")
        siteid = options.get("siteid")
        station_file = options.get("stations_file")
        if station_file is not None:
            ids = [siteid] if isinstance(siteid, str) else list(siteid or ())
            from monetio_rust.readers import _read_station_id_file

            siteid = list(dict.fromkeys([*ids, *_read_station_id_file(str(station_file), opener)]))
        box = options.get("box")
        country = options.pop("country", None)
        state = options.pop("state", None)
        layout = options.pop("layout", "parquet")
        if siteid is None and box is None and country is None and state is None:
            raise ValueError("Provide at least one of siteid/box/country/state to select stations.")
        stations = ghcnh.read_station_list(**storage_options)
        selected = ghcnh.select_stations(
            stations, siteid=siteid, box=box, country=country, state=state
        )
        if selected.empty:
            raise ValueError("Station selection matched no GHCNh stations.")
        options["siteid"] = selected.siteid.astype(str).tolist()
        options.pop("stations_file", None)
        return ghcnh.build_urls(ghcnh._to_datetime_index(dates), selected, layout=layout)

    if source in {"airnow", "aqs"}:
        if dates is None:
            raise ValueError("Must provide either 'files' or 'dates'.")
        daily = options.pop("daily", False)
        if source == "airnow":
            from .readers.airnow import build_urls

            urls, _ = build_urls(dates, daily=daily)
            options.setdefault("add_metadata", True)
            return urls.tolist()

        from .readers.aqs import _get_param_list, build_urls

        params = _get_param_list(options.pop("param", None))
        urls, names = build_urls(params, dates, daily=daily)
        return names if options.pop("local", False) else urls

    if source == "aeronet":
        from datetime import UTC, datetime

        import pandas as pd

        from .readers.aeronet import build_urls

        if dates is None:
            now = datetime.now(UTC).replace(tzinfo=None)
            dates = pd.date_range(
                start=now.replace(hour=0, minute=0, second=0, microsecond=0), end=now, freq="h"
            )
        return build_urls(
            dates,
            product=options.pop("product", "AOD15"),
            inv_type=options.pop("inv_type", None),
            daily=options.pop("daily", False),
            lunar=options.pop("lunar", False),
            n_chunks=options.pop("n_chunks", None),
            siteid=options.get("siteid"),
            latlonbox=options.get("latlonbox"),
        )

    if source == "openaq_aws":
        from .readers import openaq_aws

        if dates is None:
            raise ValueError("Must provide either 'files' or 'dates'.")
        dates = openaq_aws._to_datetime_index(dates).dropna()
        siteid = options.pop("siteid", None)
        if options.pop("find_paths", True):
            paths = openaq_aws.get_paths(
                dates,
                siteid=siteid,
                country=options.pop("country", None),
                provider=options.pop("provider", None),
            )
            return [f"s3://{path}" for path in paths]
        if siteid is None:
            raise ValueError("Must provide 'siteid' when 'find_paths' is false.")
        return openaq_aws.build_urls(dates, siteid)

    if source == "ndbc":
        from .readers.ndbc import build_urls

        stations = options.pop("stations", None)
        if stations is None:
            raise ValueError("Must provide either 'files' or 'stations'.")
        return build_urls(
            stations, years=options.pop("years", None), realtime=options.pop("realtime", True)
        )

    if source in {"ish", "ish_lite"}:
        import numpy as np
        import pandas as pd

        from .readers.drivers import FileUtility
        from .readers.ish import ISH

        if dates is None:
            raise ValueError(f"{source}: provide 'dates' or explicit 'files'.")
        index = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates)))
        ish = ISH()
        ish.source = options.pop("source", None) or ish.source
        ish.read_ish_history(dates=index)
        filters = {name: options.pop(name, None) for name in ("box", "country", "state", "site")}
        if sum(value is not None for value in filters.values()) > 1:
            raise ValueError("Only one of 'box', 'country', 'state' or 'site' can be used.")
        stations = ish.history
        if filters["box"] is not None:
            latmin, lonmin, latmax, lonmax = filters["box"]
            stations = ish.subset_sites(latmin=latmin, lonmin=lonmin, latmax=latmax, lonmax=lonmax)
        for key, column in (("country", "ctry"), ("state", "state"), ("site", "station_id")):
            if filters[key] is not None:
                stations = stations.loc[stations[column] == filters[key]]
        lite = source == "ish_lite"
        paths = ish.build_urls(dates=index, sites=stations, lite=lite).name.tolist()
        if lite and ish.source == "aws" and paths:
            fs = FileUtility.get_fs(paths[0], storage_options)
            published = {
                fs.unstrip_protocol(path)
                for prefix in dict.fromkeys(path.rsplit("/", 1)[0] for path in paths)
                for path in fs.ls(prefix, detail=False)
            }
            paths = [path for path in paths if path in published]
        return paths

    if source in {"surfrad", "solrad", "crn"}:
        from ._lazy import get_reader_class

        reader = get_reader_class(source)()
        if dates is None:
            raise ValueError(f"{source}: provide 'dates' or explicit 'files'.")
        options.pop("dates")
        if source == "crn":
            paths, _ = reader.build_urls(
                dates,
                daily=options.pop("daily", False),
                sub_hourly=options.pop("sub_hourly", False),
                latlonbox=options.pop("latlonbox", None),
            )
            return paths
        sites = options.pop("sites", None)
        if sites is None:
            raise ValueError(f"{source}: provide 'sites' to discover the requested dates.")
        return reader.build_urls(dates, sites)

    if source == "cems":
        import numpy as np
        import pandas as pd

        from .readers.cems import build_url

        if dates is None:
            raise ValueError("Must provide either 'files' or 'dates'.")
        states = options.pop("states", "md")
        states = [states] if isinstance(states, str) else states
        months = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(dates))).to_period("M").unique()
        return [build_url(month.to_timestamp(), state) for month in months for state in states]

    if source == "openaq" and dates is not None:
        from .readers.openaq import build_urls

        return list(build_urls(dates))

    if source in {"skynet", "nadp"}:
        from ._lazy import get_reader_class

        reader = get_reader_class(source)()
        siteid = options.pop("siteid", None)
        if source == "nadp":
            return reader.build_url(
                network=options.pop("network", "NTN"),
                siteid=siteid,
                weekly=options.pop("weekly", True),
            )
        if dates is None:
            raise ValueError(f"{source}: provide 'dates' or explicit 'files'.")
        options.pop("dates")
        return reader.build_urls(dates, siteid=siteid, product=options.pop("product", "AOT"))

    if source == "gml_ozonesonde" and dates is not None:
        import numpy as np
        import pandas as pd

        from .readers.gml_ozonesonde import discover_files

        index = pd.DatetimeIndex(np.atleast_1d(pd.to_datetime(options.pop("dates"))))
        catalog = discover_files(location=options.pop("location", None))
        return catalog.loc[catalog.time.between(index.min(), index.max()), "url"].tolist()

    raise ValueError(f"{source}: provide explicit 'files' for the Rust backend")
