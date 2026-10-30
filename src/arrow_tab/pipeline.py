class ArrowTabPipeline:
    def __init__(self, datasource_name: str):
        pass

    def plan(self):
        return PlanInfo()

    def build_hyper(self):
        return BuildInfo()

    def publish(self):
        return PublishInfo()

    def run(self):
        self.plan()
        self.build_hyper()
        return self.publish()


class PlanInfo:
    pass


class BuildInfo:
    pass


class PublishInfo:
    pass
