class MQTTTopicNode:
    def __init__(self, level=None):
        self.level = level
        self.children: dict[str, MQTTTopicNode] = {}
        self.is_terminal = False
        self.topic = None

    def add_child(self, level: str):
        """Add or return existing child node."""
        if level not in self.children:
            self.children[level] = MQTTTopicNode(level)
        return self.children[level]

    def insert(self, levels: list[str], full_topic: str):
        """Recursively insert a topic path into the tree."""
        node = self
        for level in levels:
            node = node.add_child(level)
        node.is_terminal = True
        node.topic = full_topic

    def find_overlaps(self, new_levels: list[str], depth: int = 0):
        """Yield all existing topics that overlap with the given topic path."""
        # Reached end of new topic
        if depth >= len(new_levels):
            if self.is_terminal:
                yield self.topic
            return

        current_level = new_levels[depth]

        # If new topic includes '#' — it matches everything below this node
        if current_level == "#":
            yield from self.collect_all_topics()
            return

        # Existing topic has '#' at this level
        if "#" in self.children and self.children["#"].is_terminal:
            yield self.children["#"].topic

        # Wildcard matches
        if current_level == "+":
            # '+' in new topic → all children are potential matches
            for child in self.children.values():
                if child.level != "#":  # '#' handled above
                    yield from child.find_overlaps(new_levels, depth + 1)
        else:
            # Existing '+' wildcard
            if "+" in self.children:
                yield from self.children["+"].find_overlaps(new_levels, depth + 1)

            # Exact match
            if current_level in self.children:
                yield from self.children[current_level].find_overlaps(
                    new_levels, depth + 1
                )

    def collect_all_topics(self):
        """Yield all terminal topics under this node."""
        if self.is_terminal:
            yield self.topic
        for child in self.children.values():
            yield from child.collect_all_topics()


class MQTTOverlapDetector:
    """
    Efficient MQTT topic overlap detector using a hierarchical tree.
    """

    def __init__(self):
        self.root = MQTTTopicNode()
        self.topics = []
        self.overlaps = []

    def add_topic(self, topic: str):
        """Add a topic and detect overlaps."""
        self.topics.append(topic)
        levels = topic.split("/")

        # Find overlaps (generator avoids building large lists in memory)
        conflicts = list(self.root.find_overlaps(levels))

        for c in conflicts:
            self.overlaps.append((topic, c))

        self.root.insert(levels, topic)
        return conflicts

    def get_all_overlaps(self):
        """Return tuple (has_overlap, overlapping_pairs)."""
        return bool(self.overlaps), self.overlaps

    def get_topics(self):
        """Return all added topics."""
        return self.topics.copy()


def check_mqtt_overlap_optimized(topics):
    """
    Check for overlaps in MQTT topics using a tree-based approach.
    """
    detector = MQTTOverlapDetector()
    for topic in topics:
        detector.add_topic(topic)
    return detector.get_all_overlaps()


# Example usage
if __name__ == "__main__":
    test_topics = [
        "home/+/temperature",
        "home/bedroom/temperature",
        "home/bedroom/humidity",
        "sensors/#",
        "sensors/temp/room1",
        "+/bedroom/+",
        "office/#",
        "office/floor1/room5",
    ]

    print("=== Incremental Detection ===")
    detector = MQTTOverlapDetector()
    for topic in test_topics:
        conflicts = detector.add_topic(topic)
        if conflicts:
            print(f"✗ '{topic}' overlaps with: {conflicts}")
        else:
            print(f"✓ '{topic}' - no conflicts")

    print("\nSummary:")
    has_overlap, pairs = detector.get_all_overlaps()
    print(f"Has overlap: {has_overlap}")
    for a, b in pairs:
        print(f"  • '{a}' ↔ '{b}'")
