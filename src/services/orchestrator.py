from math import log
from typing import Callable
from core.models.submissions import Submission
from core.models.instances import Instance
from core.models.nodes import Node
from core.ports.repos import InstanceRepo,NodeRepo,SubmissionRepo,UnitOfWork
from core.ports.transport import TransportLayer
from services.events import EventManager
from logging import getLogger

logger = getLogger(__name__)

CANCEL_ORDER = ('pending', 'starting', 'running')  # cheapest to cancel first


class  Orchestrator:
    def __init__(self,
                 transport_layer: TransportLayer,
                 score_function:Callable[[Instance,Submission,Node],float]) -> None:
        self.score = score_function
        self.transport = transport_layer
        
    async def tick(self,
                   tick_number:int,
                   instance_repo:InstanceRepo,
                   node_repo:NodeRepo,
                   submission_repo:SubmissionRepo,
                   unit_of_work:UnitOfWork,
                   event_manager:EventManager
                   )->None:
       
       self.tick_number = tick_number 
       self.nodes = node_repo
       self.instances = instance_repo
       self.submissions = submission_repo
       self.unit_of_work = unit_of_work
       self.events = event_manager
    
       await self.reconcile()
       self.reconcile_replicas()
       await self.resend_signals()
       self.schedule()

    def reconcile_replicas(self)->None:
        """Converge the number of live instances of each submission to its desired_instances.
        Level-triggered: it compares counts every tick, so it is safe against repeated or missed API calls."""
        for submission in self.submissions.get_all():
            instances = self.instances.get_by_submission_id(submission.id)
            counted = [i for i in instances if i.state not in ('canceling', 'canceled')]
            diff = len(counted) - submission.desired_instances

            if diff < 0:
                for _ in range(-diff):
                    self.instances.create(Instance(submission_id=submission.id))
            elif diff > 0:
                victims = sorted(
                    (i for i in counted if i.state in CANCEL_ORDER),
                    key=lambda i: CANCEL_ORDER.index(i.state),
                )[:diff]
                for victim in victims:
                    if victim.state == 'pending':
                        self.events.on_canceled(victim)   # nothing exists yet, just drop it
                    else:
                        self.events.on_canceling(victim)  # resend_signals omits it, the agent stops it

    def schedule(self)->None:
        for instance in self.instances.get_in_state('pending'): 
            best_score = 0
            selected_node = None
            for node in self.nodes.get_in_state('alive'):
                submission = self.submissions.get_by_id(instance.submission_id)
                assert submission
                current_score = self.score(instance,submission,node) #A node that does not fit or meet the instance requirements, has score 0
                if current_score>best_score: 
                    selected_node = node
                    best_score =current_score
            if selected_node: #We take the best node that fits according to the score function if such node exists
                self.events.on_starting(instance,selected_node)

    async def resend_signals(self):
        for node in self.nodes.get_in_state('quarantine'):
            logger.info(f"Setting desired state of node {node} to not have an instance because is in quarantine")
            try:
                await self.transport.set_desired_state(node.id,self.tick_number ,[])
            except Exception as e:
                logger.error(f"Error setting desired state for node {node.id}: {e}")

        for node in self.nodes.get_in_state('alive'):
            desired_state = []
            for instance in self.instances.get_by_node_id(node.id):
                if instance.state =='starting' or instance.state=='running':
                    stored_submission = self.submissions.get_by_id(instance.submission_id)
                    assert stored_submission
                    desired_state.append((instance,stored_submission))
            try:
                await self.transport.set_desired_state(node.id,self.tick_number,desired_state)
            except Exception as e:
                logger.error(f"Error setting desired state for node {node.id}: {e}")

    async def reconcile(self):

        #The stored nodes are a subset of real nodes, if a real node dies, still counts
        for real_node in self.transport.nodes_report():

            #Known node
            if stored_node := self.nodes.get_by_id(real_node.id): 
                #Note that real node can only have 2 states alive or dead
                #If states are the same, there is nothing else to do,and real node
                #Only the valid non redundant cases are listed
                if real_node.state == 'alive' and stored_node.state =='dead':
                    logger.info(f"Node {real_node} was incorrectly declared as dead")
                    
                    self.events.on_quarantine(real_node)
                elif real_node.state == 'dead' and stored_node.state == 'alive':
                    logger.info(f"Node {real_node} died")
                    
                    self.events.on_dead(real_node)
                elif stored_node.state=='quarantine' and self.is_clean(stored_node.id):
                    logger.info(f"Node {stored_node} has completed it's quarantine and is clean")
                    
                    self.events.on_alive(real_node)
                
                #We can ask a real node instances if and only if is not dead and is known
                if not real_node.state =='dead':
                    try:
                        await self.reconcile_instances(real_node.id)
                    except Exception as e:
                        logger.error(f"Error reconciling instances for node {real_node.id}: {e}")
            #New node
            else:
                self.events.on_node_joined(real_node)

    def is_clean(self,node_id:str):
        for instance in self.instances.get_by_node_id(node_id):
            if instance.state != 'finished' and instance.state != 'canceled':
                return False
        return True


    async def reconcile_instances(self,node_id:str):
        instance_report = await self.transport.report_observed_state(node_id)
        for instance in self.instances.get_by_node_id(node_id):
            real_instance = instance_report.get(instance.id,None)
            if not real_instance:
                #A cancel that landed while `docker run` was in flight leaves no container behind
                if instance.state == 'canceling':
                    self.events.on_canceled(instance)
                continue
            
            if instance.state == 'starting' and real_instance.state=='running':
                self.events.on_running(real_instance)   
                            
            elif instance.state =='canceling' and real_instance.state == 'finished':
                self.events.on_canceled(real_instance)

            #In case it ends quick
            elif instance.state =='starting' and real_instance.state=='finished':
                self.events.on_finished(real_instance)

            elif instance.state == 'running' and real_instance.state == 'finished':
                self.events.on_finished(real_instance)