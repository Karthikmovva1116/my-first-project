from storage import Storage

def get_config(db_path="queuectl.db"):
    s = Storage(db_path)
    return s.get_all_config()

class Config:
    def __init__(self, db_path="queuectl.db"):
        self.s = Storage(db_path)

    def set(self, key, value):
        self.s.set_config(key, value)

    def get(self, key, default=None):
        return self.s.get_config(key, default)
