from pathlib import Path
from dagster import EnvVar, ConfigurableResource
from dagster_dbt import DbtCliResource

class DbtConfig(ConfigurableResource):
    """Configuration adaptable pour dbt selon l'environnement"""
    target: str = "local"  # local | dev | prod
    
    @property
    def project_dir(self) -> Path:
        return Path("../dbt").resolve()
    
    @property
    def profiles_dir(self) -> Path:
        return self.project_dir

    def get_dbt_resource(self) -> DbtCliResource:
        return DbtCliResource(
            project_dir=str(self.project_dir),
            profiles_dir=str(self.profiles_dir),
            target=self.target
        )