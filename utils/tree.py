from abc import ABC, abstractmethod
from collections import defaultdict, deque

class NotFoundParentError(Exception):
    def __init__(self, name: str, connect_to: str):
        self.message = f"Not found parent for node with name: {name}. Parent name {connect_to}"
        super().__init__(self.message)

class MultipleRootsError(Exception):
    def __init__(self, first_root: str, second_root: str):
        self.message = f"Trying to add new tree root: {second_root}, but tree already has root {first_root}"
        super().__init__(self.message)

class NotFoundRootError(Exception):
    def __init__(self):
        self.message = f"Not found root in cluster"
        super().__init__(self.message)

class TreeNode(ABC):

    @property
    @abstractmethod
    def name(self) -> str:
        pass

    @property
    @abstractmethod
    def connect_to(self) -> str | None:
        pass

class Tree:
    def __init__(self, nodes: list[TreeNode]):
        self.children: dict[str, list[TreeNode]] = defaultdict(list)
        self.parents: dict[str, TreeNode] = {}
        self.nodes = nodes
        self.root = None

        nodes_dict: dict[str, TreeNode] = {node.name: node for node in nodes}
        for node in nodes:
            if node.connect_to is None:
                if self.root is not None:
                    raise MultipleRootsError(self.root, node.name)
                self.root = node
                continue

            if node.connect_to not in nodes_dict.keys():
                raise NotFoundParentError(node.name, node.connect_to)

            self.children[node.connect_to].append(node)
            self.parents[node.name] = nodes_dict[node.connect_to]

        if self.root is None:
            raise NotFoundRootError()

    def bfs(self):
        queue = deque([self.root])
        while queue:
            node = queue.popleft()
            yield node
            queue.extend(self.children[node.name])

    def find_parent_node(self, name: str) -> TreeNode:
        return self.parents[name]
