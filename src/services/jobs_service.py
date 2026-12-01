from datetime import datetime
from logging import getLogger
from typing import Optional
from uuid import uuid4

from core.common.result import DataResult, Result
from core.dtos.instances import (
    Instance as InstanceDTO,
    InstanceMetadata,
    InstanceOutcome,
)
from core.dtos.jobs import (
    Job,
    JobMetadata,
    JobSubmission,
    UpdatedDesiredInstances,
)
from core.models.instances import (
    Instance
)
from core.ports.repos import SubmissionRepo,InstanceRepo,UnitOfWork
from typing import Literal

logger = getLogger(__name__)


class JobsService:
    def __init__(self,submissions:SubmissionRepo,instances:InstanceRepo,unit_of_work:UnitOfWork) -> None:
        self.submissions = submissions
        self.instances = instances
        self.unit_of_work = unit_of_work
        
    def submit_job(self, submission: JobSubmission) -> str:
        
        submission_model = submission.to_model()
        self.submissions.create(submission_model)
        
        logger.info(f"Processing submission {submission_model}")
        
        for _ in range(submission_model.desired_instances):
            instance =  Instance(submission_id=submission_model.id)
            self.instances.create(instance)
        
        self.unit_of_work.save()
        
        return submission_model.id

    def list_jobs(self) -> list[Job]:
        jobs = []
       
        for submission in self.submissions.get_all():
            pending = running = 0
            instances_dtos = [] 
            for instance in self.instances.get_by_submission_id(submission.id):
                if instance.state == 'pending':
                    pending += 1
                if instance.state == 'running':
                    running += 1
                instances_dtos.append(InstanceDTO.from_model(instance))

            jobs.append(
                Job(pending=pending,
                    running=running,
                    instances=instances_dtos,
                    spec=None,
                    job_metadata=None))

        return jobs

    def get_job(self, job_id: str) -> Optional[Job]:
        if submission:= self.submissions.get_by_id(job_id):
            instances = self.instances.get_by_submission_id(submission.id)
            pending = running =0
            instances_dtos:list[InstanceDTO] = []
            for instance in instances:
                if instance.state == 'pending':
                    pending += 1
                if instance.state == 'running':
                    running += 1
                instances_dtos.append(InstanceDTO.from_model(instance))
                
            job = Job(pending=pending,
                      running=running,
                      instances=instances_dtos,
                      spec=None,
                      job_metadata=None)
            
            return job
        
        return None
        
        

    def get_instance(self, instance_id: str) -> Optional[InstanceDTO]:
        if instance:=self.instances.get_by_id(instance_id):
           return InstanceDTO.from_model(instance)
        
        logger.warning(f"Instance {instance_id} not found")
        return None

    def change_instances(
        self, 
        job_id: str,
        update: UpdatedDesiredInstances
    ) ->bool:
    
        if submission:= self.submissions.get_by_id(job_id):
            if update.desired_instances > submission.desired_instances:
                #Create new instances
                for _ in range(update.desired_instances - submission.desired_instances):
                    instance = Instance(submission_id=submission.id)
                    self.instances.create(instance)

            elif update.desired_instances < submission.desired_instances:
                #TODO Cancel instances carefully to avoid a race condition with scheduler
                raise NotImplementedError()

            submission.desired_instances = update.desired_instances
            self.submissions.update(submission)
            self.unit_of_work.save()
            return True
        
        return False