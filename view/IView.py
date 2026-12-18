from abc import ABC, abstractmethod


class IView(ABC):
    """UI for observing the cluster. Implementations own the presentation
    technology (tmux, web, terminal, ...) and must not leak it to callers."""

    @abstractmethod
    def show_nodes(self) -> None:
        """Start the interactive view. Blocks until the user detaches/quits."""
        pass

    @abstractmethod
    def close(self) -> None:
        """Tear down any UI resources (session, window, watchers)."""
        pass