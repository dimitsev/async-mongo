class RoiError(IndexError):
    pass


class CacheError(Exception):
    pass


class RemoteException(Exception):

    def __init__(self, info: dict):
        self.type_name = info["type"]
        self.module = info["module"]
        self.remote_args = info["args"]
        self.attrs = info["attrs"]
        self.remote_traceback = info["traceback"]
        attrs_str = f"\nAttributes: {self.attrs}" if self.attrs else ""
        super().__init__(
            f"{self.module}.{self.type_name}({', '.join(self.remote_args)}){attrs_str}\n\n"
            f"Server traceback:\n{self.remote_traceback}"
        )
