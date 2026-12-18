from entities.postgres_cluster import PostgresCluster
from view.IView import IView
from view.TmuxView import TmuxView


class UnknownViewException(Exception):
    def __init__(self, view_type: str):
        super().__init__(f"Unknown view type: {view_type}")


class SViewFactory:

    @staticmethod
    def create_view(view_type: str, postgres_cluster: PostgresCluster) -> IView:
        match view_type:
            case "tmux":
                return TmuxView(postgres_cluster=postgres_cluster)
            case _:
                raise UnknownViewException(view_type)