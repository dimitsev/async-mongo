import typing
import functools
import collections
import datetime
import pickle
import hashlib
import time
import contextlib

import pymongo
import gridfs
import bson
import dill
import numpy as np
import pandas as pd
import pyarrow
from influxdb_client import InfluxDBClient
from tqdm.auto import tqdm

from .architectures.standalone import find_and_process
from .link_resolvers import get_link_resolver
from .process_fns import flatten_dict, get_process_fn


def _rotate_vector(
    vec: np.ndarray, # shape (N,2) or (2,)
    theta_deg: float,
):
    theta = np.deg2rad(theta_deg)
    R = np.array([
        [np.cos(theta), -np.sin(theta)],
        [np.sin(theta),  np.cos(theta)]
    ])
    return vec @ R.T


class DataLoader:
    
    r"""
    Either instantiate:
    
    conn = ["10.0.0.10", 27017, "m1_experiment_v2", "experiment_data"]
    db = DataLoader(*conn)
    rois = db.get_rois(19291)[0]      # a new pymongo connection is opened and then closed
    params = db.get_parameters(19291) # a new pymongo connection is opened and then closed
    configs = db.get_configs(19291)   # a new pymongo connection is opened and then closed
    
    
    Or use as a context manager:
    
    with DataLoader(*conn) as db:         # a new pymongo connection is opened
        rois = db.get_rois(19291)[0]      # the open connection is used
        params = db.get_parameters(19291) # the open connection is used
        configs = db.get_configs(19291)   # the open connection is used
                                          # the connection is closed upon exiting the `with`-context
    
    
    Async methods are easiest to use with instantiation:
    
    db = DataLoader(*conn)
    df = await db.load_data({"exp_num": 17085}) # INSIDE JUPYTER NOTEBOOK OR INSIDE .py FILE'S ASYNC CODE
    df = asyncio.run(db.load_data({"exp_num": 17085})) # INSIDE .py FILE'S REGULAR CODE
    
    INSIDE JUPYTER NOTEBOOK OR INSIDE .py FILE'S ASYNC CODE, you can also use the async context manager:
    
    async with DataLoader(*conn) as db:  # a new pymongo connection is opened
        df = await db.load_data(...)     # the open connection is used for heavy-duty data loading; processing runs in parallel
        df = await db.load_data(...)     # the open connection is used for heavy-duty data loading; processing runs in parallel
                                         # the connection is closed upon exiting the `async with`-context
    """
    
    def __init__(self, db_address="10.0.0.11", db_port=27017, db_name="m1_experiment_v2"):
        self.ip = db_address
        self.port = db_port
        self.exp_database = db_name
        self._mongo = None
        self._mongo_async = None
        
        # self._mongo_experiment_db = getattr(self._mongo_client, db_name)
        # self._mongo_experiment_db_gridfs = gridfs.GridFS(self._mongo_experiment_db)
    
    
    ###########################
    # context manager support #
    ###########################
    
    def __enter__(self):
        self._mongo = pymongo.MongoClient(self.ip, self.port)
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self._mongo.close()
        self._mongo = None
    
    @contextlib.contextmanager # turns this generator function into a context manager with `__enter__` and `__exit__` dummy methods
    def _get_mongo(self):
        if self._mongo is not None:
            yield self._mongo # when control returns here, nothing happens (connection is closed later in `DataLoader.__exit__`)
        else:
            with pymongo.MongoClient(self.ip, self.port) as mongo:
                yield mongo # when control returns here, the pymongo connection is closed
    
    
    #################################
    # async context manager support #
    #################################
    
    async def __aenter__(self):
        self._mongo_async = pymongo.asynchronous.mongo_client.AsyncMongoClient(self.ip, self.port)
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self._mongo_async.close()
        self._mongo_async = None
    
    @contextlib.asynccontextmanager # turns this generator function into an async context manager with `__aenter__` and `__aexit__` dummy methods
    async def _get_mongo_async(self):
        if self._mongo_async is not None:
            yield self._mongo_async # when control returns here, nothing happens (connection is closed later in `DataLoader.__aexit__`)
        else:
            async with pymongo.asynchronous.mongo_client.AsyncMongoClient(self.ip, self.port) as mongo:
                yield mongo # when control returns here, the pymongo connection is closed
    
    
    ################
    # data loading #
    ################

    async def load_data(self, **kwargs) -> pd.DataFrame:
        
        r"""See `def load_new_data` below for the list of arguments!"""
        
        exp_nums = kwargs.get("selector", {}).get("exp_num", {})
        if isinstance(exp_nums, dict):
            exp_nums = exp_nums.get("$in", [])
        else:
            exp_nums = [exp_nums]
        
        extract_fn_unique_id = hashlib.sha256(dill.dumps(kwargs.get("extract_fn", {}))).hexdigest()
        
        with self._get_mongo() as mongo:
            db = mongo[self.exp_database]
            grid = gridfs.GridFS(db)
            
            all_dfs = []
            for exp_num in exp_nums:
                selector = {"exp_num": exp_num, "extract_fn_key": extract_fn_unique_id}
                
                old_obj_id_analysis = None
                old_df = None
                max_eval_date = None
                
                if not kwargs.get("reextract", False):
                    analysis_doc = db["analysis"].find_one(selector, sort=[("date", -1)])
                    if analysis_doc is not None and "data" in analysis_doc.keys():
                        old_obj_id_analysis = analysis_doc["data"]
                        with grid.get(old_obj_id_analysis) as grid_out:
                            old_df = pyarrow.feather.read_feather(grid_out)
                        max_eval_date = old_df["parameters.date"].max()
                
                new_selector = {"exp_num": exp_num}
                if max_eval_date is not None:
                    new_selector["date"] = {"$gt": max_eval_date}
                
                new_df = await self.load_new_data(selector=new_selector, **kwargs)
                merged_df = new_df if old_df is None else pd.concat([old_df, new_df], ignore_index=True)
                
                if not merged_df.empty:
                    all_dfs.append(merged_df)
                    
                    if old_df is None or len(merged_df) != len(old_df): # `merged_df` contains newly extracted data
                        sink = pyarrow.BufferOutputStream()
                        pyarrow.feather.write_feather(merged_df, sink)
                        selector["data"] = grid.put(sink.getvalue().to_pybytes())
                        
                        selector["date"] = datetime.datetime.now()
                        
                        db["analysis"].update_one(
                            filter = {"exp_num": exp_num, "extract_fn_key": extract_fn_unique_id},
                            update = {"$set": selector},
                            upsert = True,
                        )
                        
                        if old_obj_id_analysis is not None:
                            grid.delete(old_obj_id_analysis)
        
        concat = pd.concat(all_dfs, ignore_index=True) if len(all_dfs) > 0 else pd.DataFrame()
        if (n := kwargs.get("n_datapoints", -1)) > 0:
            return concat[:n]
        return concat
    
    
    async def load_new_data(
        self,
        ### WHICH EXPERIMENTAL SHOTS TO LOAD ###
        selector: dict, # example selector: {'exp_num': 17102, 'date': {'$gt': pd.Timestamp('2025-11-01 15:24:30.642000')}}
        sort_direction: int = 1, # start from oldest shot = +1; start from newest shot = -1
        ignore_first_n: int = 0, # first n shots are skipped; effect depends on `sort_direction`
        n_datapoints: int = -1, # max. number of shots to load (after skipping `ignore_first_n`!); effect depends on `sort_direction`
        
        ### WHICH KEYS TO LOAD ###
        # only exact keys, **no regex**!
        exclude_keys: list[str] = [ # these keys never leave the Mongo server
            "_id",
            "files",
            "parameters.config", # use `.get_configs(exp_num)` below
            "parameters.lecroy_scope",
            # "parameters.runid",
            # "parameters.name",
            # "parameters.description",
            # "parameters.sequence_type",
        ],
        include_keys: list[str] = [], # **only** these keys leave the Mongo server; **overrides** `exclude_keys`!
        
        ### WHICH ORCA PICTURES TO LOAD (`link_resolver` ARGUMENTS) ###
        # You can give numbers that don't exist in the database; they have no effect.
        orca_exclude: dict[str, list[int]] = {"bottom": [], "top": []}, # these pictures never leave the Mongo server
        orca_include: dict[str, list[int]] = {"bottom": [], "top": []}, # **only** these pictures leave the Mongo server; **overrides** `orca_exclude`!
        include_orca_doc_id: bool = False, # whether to load mongo's "_id" key together with the pictures
        
        ### POST-PROCESSING OPTIONS (`process_fn` ARGUMENTS) ###
        extract_fn: typing.Callable = lambda doc: doc, # function that takes no arguments besides `doc: dict` and handles the pictures
        toss_keys: list[str] = [], # these keys are deleted; accepts regex
        keep_keys: list[str] = [], # **only** these keys are kept; accepts regex; **overrides** `toss_keys`!
        record_processing_time: bool = False,
        
        ### `.load_data()` ARGUMENTS ###
        reextract: bool = False,
        
    ) -> pd.DataFrame:
        
        r"""
        Use `def load_data` above, because that maintains and reads out a
        cache of previously extracted dataframes to speed up the loading.
        
        If it doesn't run as before and you are inside a jupyter
        notebook (or inside an async function), put `await` in
        front of it:
        `df = await db.load_images(...)`
        
        In a python file, wrap it in:
        `df = asyncio.run(db.load_images(...))`
        """
        
        find_kwargs = {}
        find_kwargs["filter"] = {f"parameters.{k.removeprefix("parameters.")}": v for k, v in selector.items() if v is not None}
        find_kwargs["sort"] = [("parameters.date", sort_direction)]
        find_kwargs["skip"] = ignore_first_n
        if n_datapoints > 0:
            find_kwargs["limit"] = n_datapoints
        if len(exclude_keys) > 0:
            find_kwargs["projection"] = {k: False for k in exclude_keys}
        if len(include_keys) > 0:
            find_kwargs["projection"] = {k: True for k in include_keys}
        
        link_resolver = get_link_resolver(
            orca_exclude = orca_exclude,
            orca_include = orca_include,
            include_orca_doc_id = include_orca_doc_id,
        )
        
        process_fn = get_process_fn(
            extract_fn = extract_fn,
            toss_keys = toss_keys,
            keep_keys = keep_keys,
            record_processing_time = record_processing_time,
        )
        
        async with self._get_mongo_async() as mongo:
            shot_dicts_list = await find_and_process(
                mongo = mongo,
                database = self.exp_database,
                collection = "experiment_data",
                link_resolver = link_resolver,
                process_fn = process_fn,
                **find_kwargs,
            )
        
        return pd.DataFrame(shot_dicts_list)
    
    
    async def load_images(
        self,
        exp_nums: int|list[int],
        ignore_first_n: int = 0, # first n shots are skipped
        n_datapoints: int = 100, # max. number of shots to load (after skipping `ignore_first_n`!)
        extract_fn: typing.Callable = lambda doc: doc, # function that takes no arguments besides `doc: dict` and handles the pictures
        picture_names: list[str] = [], # 
    ):
        r"""
        Legacy function that is unnecessary now but people have
        used it a lot, so I would get crucified for removing it.
        
        If it doesn't run as before and you are inside a jupyter
        notebook (or inside an async function), put `await` in
        front of it:
        `df = await db.load_images(...)`
        
        In a python file, wrap it in:
        `df = asyncio.run(db.load_images(...))`
        """
        
        if not isinstance(exp_nums, collections.abc.Iterable):
            exp_nums = [exp_nums]
        
        df = await self.load_new_data(
            selector = {"exp_num": {"$in": exp_nums}},
            ignore_first_n = ignore_first_n,
            n_datapoints = n_datapoints,
            extract_fn = extract_fn,
        )
        
        if not picture_names:
            regex = r"^((pictures\.(?!_))|(parameters\.date)|(parameters\.name)|(parameters\.exp_num)|(rects_(0-9)+))"
        else:
            pic_filter = "(" + ")|(".join(["pictures." + p for p in picture_names]) + ")"
            regex = fr"^({pic_filter}|(parameters\.date)|(parameters\.name)|(parameters\.exp_num)|(rects_(0-9)+))"
        
        return df.filter(regex=regex)
    
    
    ##############################################
    # additional data file (analysis collection) #
    ##############################################
    
    def load_additional_data(self, exp_nums: int|list[int]) -> dict:
        
        if not isinstance(exp_nums, collections.abc.Iterable):
            exp_nums = [exp_nums]
        
        with self._get_mongo() as mongo:
            doc = mongo[self.exp_database]["analysis"].find_one({"exp_num": {"$in": exp_nums}})
            obj_id = doc.get("additional_data")
            if obj_id is not None:
                grid = gridfs.GridFS(mongo[self.exp_database])
                with grid.get(obj_id) as grid_out:
                    return pickle.loads(grid_out.read())

    
    def save_additional_data(
        self,
        exp_nums: int|list[int],
        key: str,
        data, # anything
    ) -> pymongo.results.UpdateResult:
        
        if not isinstance(exp_nums, collections.abc.Iterable):
            exp_nums = [exp_nums]

        with self._get_mongo() as mongo:
            
            grid = gridfs.GridFS(mongo[self.exp_database])
            
            obj_id = mongo[self.exp_database]["analysis"].find_one(
                {"exp_num": {"$in": exp_nums}},
                projection = ["additional_data"],
            ).get("additional_data")
            
            if obj_id is not None:
                with grid.get(obj_id) as grid_out:
                    new_dict = pickle.loads(grid_out.read())
                grid.delete(obj_id)
            else:
                new_dict = {}
            
            new_dict[key] = data
            new_obj_id = grid.put(pickle.dumps(new_dict))
            res = mongo[self.exp_database]["analysis"].update_many(
                {"exp_num": {"$in": exp_nums}},
                update = {"$set": {"additional_data": new_obj_id}},
            )
            print(f"`update_many` matched {res.matched_count} and modified {res.modified_count} documents.")
            return res
    
    
    ###################
    # dataframe cache #
    ###################
    
    def load_cached_dataframe(
        self,
        exp_num: int = -1, # returns dataframe with most recent upload date, no matter the `extract_fn`
        data_obj_id: str|bson.objectid.ObjectId = "", # returns concrete dataframe; run `load_cache_metadata(exp_num)` to get ObjectIDs
    ) -> pd.DataFrame:
        
        with self._get_mongo() as mongo:
            
            if exp_num != -1:
                doc = mongo[self.exp_database]["analysis"].find_one(
                    {"exp_num": exp_num},
                    sort = [("date", -1)],
                    projection = {"data": True, "_id": False},
                )
                data_obj_id = doc["data"]
            
            if isinstance(data_obj_id, str):
                data_obj_id = bson.objectid.ObjectId(data_obj_id)

            with gridfs.GridFS(mongo[self.exp_database]).get(data_obj_id) as grid_out:
                return pyarrow.feather.read_feather(grid_out)
    
    
    def list_cached_dataframes(self, exp_num: int|list[int]) -> pd.DataFrame:
        with self._get_mongo() as mongo:
            with mongo[self.exp_database]["analysis"].find(
                {"exp_num": {"$in": exp_num if isinstance(exp_num, collections.abc.Iterable) else [exp_num]}},
            ) as cursor:
                return pd.DataFrame(list(cursor))
    
    
    ###############
    # ROI queries #
    ###############
    
    def get_rois_centers(
        self,
        exp_num: int = -1,
        pattern_id: str = "", # ObjectId string
        camera: str = "bottom",
        dx: int = 0, # horizontal translation in camera pixels
        dy: int = 0, # vertical translation in camera pixels
        angle: float = 0, # in degrees, for rotating ROIs about center of mass of array
    ) -> tuple[np.ndarray, np.ndarray]:
        
        r"""Return format: [[x0, y0], [x1, y1], ...], [aod_idx0, aod_idx1, ...]"""
        
        if pattern_id == "":
            pattern_id = self.get_parameter_values(exp_num, "TweezerStage.prepare.pattern_object_id")
        
        with self._get_mongo() as mongo:
            doc = mongo["sorting"]["rois"].find_one(
                {"pattern_object_id": bson.ObjectId(pattern_id), "camera_type": camera},
                sort = [("date", pymongo.DESCENDING)],
                projection = {"rois_centers": True, "camera_offset": True, "_id": False},
            )
        
        if doc is not None:
            
            if isinstance(doc["rois_centers"][0][0], collections.abc.Iterable):
                rois_centers = np.array([xy for xy, aod_idx in doc["rois_centers"]])
                aod_idx = np.array([aod_idx for xy, aod_idx in doc["rois_centers"]])
            else:
                rois_centers = np.array(doc["rois_centers"])
                aod_idx = np.zeros(len(rois_centers), dtype=int)
            
            if exp_num != -1:
                kx = f"user_channel.orca_camera_{camera}.settings.offset_x"
                ky = f"user_channel.orca_camera_{camera}.settings.offset_y"
                camera_offset = np.array(self.get_config_values(exp_num, [kx, ky])) - doc["camera_offset"]
            else:
                camera_offset = np.array([0, 0])
            
            rois_centers += np.array([dx, dy]) + camera_offset
            rois_centers = _rotate_vector(rois_centers, angle).astype(int).tolist()
            
            return rois_centers, aod_idx
    
    
    def get_rois(
        self,
        exp_num: int = -1,
        pattern_id: str = "", # ObjectId string
        camera: str = "bottom",
        width: int = 10, # ROI width in camera pixels
        height: int = 10, # ROI height in camera pixels
        dx: int = 0, # horizontal translation in camera pixels
        dy: int = 0, # vertical translation in camera pixels
        angle: float = 0, # in degrees, for rotating ROIs about center of mass of array
    ) -> dict[str, tuple[np.ndarray, np.ndarray]]:
        
        r"""Return format: [[x00, x01, y00, y01], [x10, x11, y10, y11], ...], [aod_idx0, aod_idx1, ...]"""
        
        r = self.get_rois_centers(exp_num=exp_num, pattern_id=pattern_id, camera=camera, dx=dx, dy=dy, angle=angle)
        if r is not None:
            rois_centers, aod_idx = r
            rx = width//2
            ry = height//2
            return np.array([[x-rx, x+rx, y-ry, y+ry] for x, y in rois_centers]), aod_idx
    
    
    #######################
    # run-related queries #
    #######################
    
    def get_current_run(self) -> dict:
        """Returns the most recent shot."""
        with self._get_mongo() as mongo:
            doc = mongo[self.exp_database]["experiment_data"].find_one(sort=[
                ("parameters.exp_num", pymongo.DESCENDING),
                ("parameters.date", pymongo.DESCENDING),
            ])
        return flatten_dict(doc)
    
    
    def get_latest_tree(
        self,
        database: str,
        collection: str,
        tree_key: str, # e.g. "parameters"
        sort_keys: list[str], # e.g. ["date"] or ["parameters.date"]
        exp_num_filter: dict,
        sub_keys: str|list[str] = "all", # e.g. "TweezerStage.prepare.pattern_object_id"
    ) -> dict:
        
        r"""Loads and returns {k: doc[f"{tree_key}.{k}"] for k in `sub_keys`}.
        `sort_keys` are sorted in descending order (e.g. newest datetime or largest exp_num first)."""
        
        if sub_keys == "all":
            projection = {tree_key: True, "_id": False}
        else:
            if isinstance(sub_keys, str):
                sub_keys = [sub_keys]
            projection = {tree_key+"."+k.removeprefix(tree_key): True for k in sub_keys} | {"_id": False}
        
        with self._get_mongo() as mongo:
            doc = mongo[database][collection].find_one(
                exp_num_filter,
                sort = [(k, pymongo.DESCENDING) for k in sort_keys],
                projection = projection,
            )
        
        for k in tree_key.split("."):
            doc = doc[k]
        
        return flatten_dict(doc)

    
    def get_configs(
        self,
        exp_num: int,
        keys: str|list[str] = "all", # e.g. "user_channel.orca_camera_bottom.settings.offset_x"
    ) -> dict:
        r"""Returns channel configs in the format {k: value for k in `keys`}."""
        return self.get_latest_tree(
            database = self.exp_database,
            collection = "experiment_data",
            tree_key = "parameters.config",
            sort_keys = ["parameters.date"],
            exp_num_filter = {"parameters.exp_num": exp_num},
            sub_keys = keys,
        )
    
    
    def get_config_values(
        self,
        exp_num: int,
        keys: str|list[str], # e.g. "user_channel.orca_camera_bottom.settings.offset_x"
    ):
        r"""Returns values of channel configs;
        either a single value or a list of values depending on `keys`."""
        if isinstance(keys, str):
            return self.get_configs(exp_num, keys)[keys]
        else:
            return [self.get_configs(exp_num, k)[k] for k in keys]
    
    
    def get_parameters(
        self,
        exp_num: int,
        keys: str|list[str] = "all", # e.g. "TweezerStage.prepare.pattern_object_id"
    ) -> dict:
        r"""Returns parameter server parameters in the format {k: value for k in `keys`}."""
        return self.get_latest_tree(
            database = "parameters",
            collection = "run_config",
            tree_key = "parameters",
            sort_keys = ["date"],
            exp_num_filter = {"exp_num": exp_num},
            sub_keys = keys,
        )
    
    
    def get_parameter_values(
        self,
        exp_num: int,
        keys: str|list[str], # e.g. "TweezerStage.prepare.pattern_object_id"
    ):
        r"""Returns values of parameter server parameters;
        either a single value or a list of values depending on `keys`."""
        if isinstance(keys, str):
            return self.get_parameters(exp_num, keys)[keys]
        else:
            return [self.get_parameters(exp_num, k)[k] for k in keys]
    
    
    ######################
    # influx integration #
    ######################
    
    def get_influx_data(self, df, measurement, sensor_type, tagname, tagvalue):
        """Adds data from Influx DB to dataframe.
        Args:
            df (pandas dataframe): The experiment's dataframe.
            measurement, sensor_type, tagname, tagvalue (str): Influx DB filters.
        Returns:
            str: The name of the new key added.
        """
        # Influx DB credentials
        bucket = "mainlab"
        org = "m1"
        token = "X1mzBM3fS4Rgb_iWOlB4onDx_G3kjpZjT1t_QP4l9pt9qm0ZmPfqljq66NtQpxtDvJETlkKVWzc0vVa8OSRfzA=="
        url = "influx.m1-gateway.local"
        # Connecting to Influx
        client = InfluxDBClient(url=url, token=token, org=org)
        query_api = client.query_api()
        # Define your time delta (e.g., 1 hour)
        time_delta = datetime.timedelta(seconds=5)
        # Finding time range of experiment
        dates = df["parameters.date_start"]
        date_start = np.min(dates)
        date_stop = np.max(dates)
        # |> range(start: {int(time.mktime(date_start.timetuple()))}, stop: {int(time.mktime(date_stop.timetuple()))})
        # |> range(start: {date_start.isoformat()}Z, stop: {date_stop.isoformat()}Z)
        # Back to the future!
        # time_diff = int(datetime.timedelta(hours=2).total_seconds())
        time_diff = 0
        # Querying for data
        query = f'''
        from(bucket: "{bucket}")
          |> range(start: {int(time.mktime(date_start.timetuple()))-time_diff}, stop: {int(time.mktime(date_stop.timetuple()))-time_diff})
          |> filter(fn: (r) => r["_measurement"] == "{measurement}")
          |> filter(fn: (r) => r["_field"] == "{sensor_type}")
          |> filter(fn: (r) => r["{tagname}"] == "{tagvalue}")
          |> aggregateWindow(every: 1s, fn: mean, createEmpty: false)
          |> yield(name: "mean")
        '''
        data = query_api.query(query)
        table = data[0]
        # Creating a data frame of [time, value] entries
        data_df = pd.DataFrame([(record.get_time(), record.get_value()) for record in table], columns=["time", "value"])
        # data_df["time"] = data_df["time"].tz_convert("Europe/Berlin")
        # Function to get window-averaged data from data_df
        def process_window(start_time, time_delta, data_df):
            end_time = start_time + time_delta
            # tz_localize just assigned a time zone
            window_data = data_df[(data_df["time"] >= start_time.tz_localize("Europe/Berlin")) & (data_df["time"] < end_time.tz_localize("Europe/Berlin"))]

            if not window_data.empty:
                return window_data["value"].mean()
            else:
                return np.nan
        # Adding a new field to the existing df
        time_delta = datetime.timedelta(seconds=5)
        df_key = f"influx_data.{measurement}.{sensor_type}.{tagname}.{tagvalue}"
        df[df_key] = df["parameters.date_start"].apply(lambda x: process_window(x, time_delta, data_df))
        # Disconnecting from Influx
        client.close()
        return df_key
