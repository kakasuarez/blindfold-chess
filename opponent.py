class Opponent:
    def __init__(self, websocket=None, rating=None, timestamp=0.0):
        self.websocket = websocket
        self.rating = rating
        self.timestamp = timestamp

    def __lt__(self, other):
        if self.rating != other.rating:
            return self.rating < other.rating
        return self.timestamp < other.timestamp
