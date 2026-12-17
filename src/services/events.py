#Triggers
#TODO Remove all unit of works stuff and clarify is to avoid the N queries problem
from logging import getLogger
logger = getLogger(__name__)
from core.ports.repos import InstanceRepo,NodeRepo,SubmissionRepo,UnitOfWork
from core.models.instances import Instance
from core.models.nodes import Node
from core.models.submissions import Submission

class EventManager:  
    """
    This class 
    responsibility is to manage the lifecycle of instances and nodes,it makes the transition,it does **NOT** check
    if was triggered right, that is responsibility of the caller
    """
    def __init__(self,unit_of_work:UnitOfWork,
                      instance_repo:InstanceRepo,
                      nodes_repo:NodeRepo,
                      submission_repo:SubmissionRepo) -> None:
        
        self.instances = instance_repo
        self.nodes = nodes_repo
        self.submissions = submission_repo
        self.unit_of_work = unit_of_work

    def on_starting(self,instance:Instance,node:Node):

        #Update instance to have the state starting and the correct node
        stored_instance =  self.instances.get_by_id(instance.id)
        assert stored_instance
        stored_instance.state = 'starting'
        stored_instance.node_id =  node.id
        self.instances.update(stored_instance)

        #Update node to reserve resources
        stored_node = self.nodes.get_by_id(node.id)
        assert stored_node
        stored_submission = self.submissions.get_by_id(instance.submission_id)
        assert stored_submission 
        stored_node.reserve_resources(stored_submission)
        self.nodes.update(stored_node)

        
        self.unit_of_work.save()

        logger.info(f"Instance {stored_instance} with submission {stored_submission} was assigned to node {stored_node}")

    def on_running(self,instance:Instance):
        #Update instance to have the state running
        stored_instance = self.instances.get_by_id(instance.id)
        assert stored_instance
        stored_instance.state = 'running'
        self.instances.update(stored_instance)

        self.unit_of_work.save()

        logger.info(f"Instance {stored_instance} is running")


    def on_canceling(self,instance:Instance):
        #Update instance to have the state canceling
        stored_instance = self.instances.get_by_id(instance.id)
        assert stored_instance
        stored_instance.state = 'canceling'
        self.instances.update(stored_instance)

        self.unit_of_work.save()

        logger.info(f"Instance {stored_instance} is canceling")

    def on_canceled(self,instance:Instance):
        # Set the instance state to canceled 
        stored_instance = self.instances.get_by_id(instance.id)
        assert stored_instance
        stored_instance.state = 'canceled'
        self.instances.update(stored_instance)

        #Release the resources of the node that was running the instance(if any)
        if stored_instance.node_id:
            stored_node = self.nodes.get_by_id(stored_instance.node_id)
            assert stored_node
            #The reported instance carries a placeholder submission_id, so use the stored one
            stored_submission = self.submissions.get_by_id(stored_instance.submission_id)
            assert stored_submission
            stored_node.release_resources(stored_submission)
            self.nodes.update(stored_node)

        self.unit_of_work.save()
        logger.info(f"Instance {stored_instance} was canceled")
        
    def on_finished(self,instance:Instance):
        # Mark instance as finished and set the outcome
        stored_instance = self.instances.get_by_id(instance.id)
    
        assert stored_instance 

        stored_instance.state = 'finished'

        stored_instance.status_code = instance.status_code
        stored_instance.stdout = instance.stdout
        stored_instance.stderr = instance.stderr
        
        
        self.instances.update(stored_instance)

        #Release the resources of the node that was running the instance
        assert stored_instance.node_id
        stored_node = self.nodes.get_by_id(stored_instance.node_id)
        assert stored_node
        stored_submission = self.submissions.get_by_id(stored_instance.submission_id)
        assert stored_submission
        stored_node.release_resources(stored_submission)
        self.nodes.update(stored_node)
        
        self.unit_of_work.save()

        logger.info(f"Instance {stored_instance} was finished")

    def on_node_joined(self,real_node:Node):   
        logger.info(f"New node {real_node} discovered, adding to the cluster")       
        node = Node(id=real_node.id,
                    state=real_node.state,
                    total_resources=real_node.total_resources.copy()
                    )
                    
        self.nodes.create(node)
        self.unit_of_work.save()
    
        #In case it dies before we observe it we check this
        if real_node.state =='alive': 
            self.on_quarantine(node)

    def on_alive(self,node:Node):
        # Mark the node as alive and clean its resources
        stored_node = self.nodes.get_by_id(node.id)
        assert stored_node
        stored_node.state = 'alive'
        stored_node.clean_resources()
        self.nodes.update(stored_node)
        
        self.unit_of_work.save()
        logger.info(f"Node {stored_node} is  now alive")

    def on_dead(self,node:Node):
        #Mark the node as dead and remove all instances that were running on it, and puts them into pending state
        stored_node = self.nodes.get_by_id(node.id)
        assert stored_node
        stored_node.state = 'dead'
        
        # This function removes all instances that were running on the node with that id and puts them into pending state
        self.instances.requeue_with_node_id(node.id)
        self.nodes.update(stored_node)

        self.unit_of_work.save()
        logger.info(f"Node {stored_node} is now dead")
    
    def on_quarantine(self,node:Node):
        # Mark the node as quarantined
        stored_node = self.nodes.get_by_id(node.id)
        assert stored_node
        stored_node.state = 'quarantine'
        self.nodes.update(stored_node)

        self.unit_of_work.save()
        logger.info(f"Node {stored_node} is put in quarantine")