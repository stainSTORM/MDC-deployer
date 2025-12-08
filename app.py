import asyncio
import datetime
import os
import random
import time
from dataclasses import dataclass, field
from typing import  Dict, List
from arkitekt_next import background, context, easy, register, startup, progress, log
from kabinet.api.schema import (
    Backend,
    Definition,
    Flavour,
    Pod,
    PodStatus,
    Release,
    Resource,
    ListFlavour,
    CudaSelector,
    update_pod,
    QualifierInput,
    list_flavours,
    FlavourFilter,
    FlavourOrder,
    Ordering,
    adeclare_backend,
    create_deployment,
    dump_logs,
    create_pod,
    aget_pod,
    my_pod_at,
    delete_pod,
    get_flavour,
    adeclare_resource,
)
from unlok_next.api.schema import (
    ManifestInput,
    Requirement,
    PublicSourceKind,
    PublicSourceInput,
    create_client,
)
import rekuest_next
import koil
from enum import Enum
from typing import Optional, Dict
import re
import subprocess
from itertools import chain
# Connect to local Dockers


ME = os.getenv("ME_ID", "FAKEGOD")
ARKITEKT_GATEWAY = os.getenv("ARKITEKT_GATEWAY", "caddy")
ARKITEKT_NETWORK = os.getenv("ARKITEKT_NETWORK", "next_default")
DRYRUN = True

class ResourceState(str, Enum):
    """Slurm node states"""
    ALLOCATED = "allocated"  # Node is allocated to one or more jobs
    COMPLETING = "completing"  # Node is in the process of completing jobs
    DOWN = "down"  # Node is unavailable for use
    DRAINED = "drained"  # Node is unavailable for use per system administrator request
    DRAINING = "draining"  # Node is currently executing jobs but will not accept new jobs
    FAIL = "fail"  # Node is expected to fail soon and is unavailable for use
    FAILING = "failing"  # Node is currently executing jobs but expected to fail soon
    FUTURE = "future"  # Node is not yet fully configured but is expected to be available
    IDLE = "idle"  # Node is not allocated to any jobs and is available for use
    MAINT = "maint"  # Node is currently in a reservation with a flag value of "maintenance"
    MIXED = "mixed"  # Node has some of its CPUs allocated while others are idle
    RESERVED = "reserved"  # Node is in an advanced reservation and not generally available
    UNKNOWN = "unknown"  # Slurm controller has not yet communicated with the node

@dataclass
class Job:
    job_id: str | None = None
    state: str | None = None
    name: str | None = None
    user: str | None = None
    nodelist: str | None = None
    comment: List[str] | None = None
    resource: List[Resource] | None = None


# Map Docker container status to PodStatus
pod_status_mapping = {
    "created": PodStatus.PENDING,
    "running": PodStatus.RUNNING,
    "paused": PodStatus.STOPPED,
    "restarting": PodStatus.PENDING,
    "removing": PodStatus.STOPPING,
    "exited": PodStatus.STOPPED,
    "dead": PodStatus.FAILED,
}


class SlurmClient:
    def __init__(self):
        pass


    def list_resources(self) -> List[Dict]:
        """Parse sinfo output and return list of node info dicts for adeclare_resource."""
        # Format: NodeName State CPUs Memory Partitions GRES
        result = os.popen("sinfo -N -h -o '%N|%t|%c|%m|%R|%G'").read()
        
        # Parse the output
        
        def parse_gres(gres_string: str) -> Dict[str, str]:
            """Parse GRES string into a dictionary of key-value pairs."""
            gres_dict = {}
            if not gres_string or gres_string == "(null)":
                return gres_dict
            
            # Split by comma to get individual GRES entries
            entries = gres_string.split(',')
            for entry in entries:
                # Match patterns like "gpu:tesla-t4:1" or "gpu_memory:no_consume:15G"
                # Also handle "localtmp:262G" (simple key:value)
                parts = entry.split(':')
                if len(parts) >= 2:
                    key = parts[0]
                    # Join remaining parts as value (handles cases with multiple colons)
                    value = ':'.join(parts[1:])
                    gres_dict[key] = value
            
            return gres_dict
        
        def map_slurm_state(slurm_state: str) -> ResourceState:
            """Map Slurm state abbreviations to ResourceState enum."""
            state_mapping = {
            'alloc': ResourceState.ALLOCATED,
            'comp': ResourceState.COMPLETING,
            'down': ResourceState.DOWN,
            'drain': ResourceState.DRAINED,
            'drng': ResourceState.DRAINING,
            'fail': ResourceState.FAIL,
            'failg': ResourceState.FAILING,
            'futr': ResourceState.FUTURE,
            'idle': ResourceState.IDLE,
            'maint': ResourceState.MAINT,
            'mix': ResourceState.MIXED,
            'resv': ResourceState.RESERVED,
            }
            
            # Remove suffixes like '*', '-', '#' from state
            clean_state = slurm_state.rstrip('*-#~')
            return state_mapping.get(clean_state, ResourceState.UNKNOWN)
        
        # Track unique nodes (sinfo outputs one line per CPU, so we need to deduplicate)
        nodes_dict = {}
        
        for line in result.strip().split('\n'):
            if not line:
                continue
            
            parts = line.split('|')
            if len(parts) < 6:
                continue
            
            node_name = parts[0]
            state = parts[1]
            cpus = parts[2]
            memory = parts[3]
            partition = parts[4]
            gres = parts[5]
            
            # Use node_name as key to avoid duplicates
            if node_name not in nodes_dict:
                gres_parsed = parse_gres(gres)
                gpu_gres = gres_parsed.get('gpu', None)
                
                # Build qualifiers list
                qualifiers = [
                    QualifierInput(key="state", value=map_slurm_state(state).value),
                    QualifierInput(key="cpus", value=str(cpus)),
                    QualifierInput(key="memory_mb", value=str(memory)),
                    QualifierInput(key="partitions", value=partition),
                ]
                
                # Add GPU qualifiers if present
                if gpu_gres:
                    # GPU vendor mapping
                    gpu_to_vendor = {
                        'a40': 'nvidia',
                        'h100': 'nvidia',
                        'h200': 'nvidia',
                        'tesla-t4': 'nvidia',
                        'tesla-v100': 'nvidia',
                        'v100': 'nvidia',
                        'a100': 'nvidia',
                        'mi250': 'amd',
                        'mi100': 'amd',
                        'radeon': 'amd',
                    }
                    
                    # Parse GPU GRES: format is "model:count" or "model:count(S:socket)"
                    # Remove socket binding suffix first: "tesla-t4:1(S:0)" -> "tesla-t4:1"
                    gpu_cleaned = gpu_gres.split('(')[0]
                    parts = gpu_cleaned.split(':')
                    
                    gpu_model = parts[0] if len(parts) > 0 else gpu_cleaned
                    qualifiers.append(QualifierInput(key="gpu", value=gpu_model))
                    
                    # Extract GPU count if present
                    if len(parts) > 1 and parts[-1].isdigit():
                        qualifiers.append(QualifierInput(key="gpu_count", value=parts[-1]))
                    
                    # Add GPU vendor if we can map it
                    vendor = gpu_to_vendor.get(gpu_model.lower())
                    if vendor:
                        qualifiers.append(QualifierInput(key="gpu_vendor", value=vendor))
                
                nodes_dict[node_name] = {
                    'local_id': node_name,
                    'name': node_name,
                    'qualifiers': qualifiers,
                    'partitions': [partition],
                    'state': map_slurm_state(state).value,
                    'cpus': int(cpus),
                    'gpu': gpu_gres,
                }
            else:
                # Add partition if it's new
                if partition not in nodes_dict[node_name]['partitions']:
                    nodes_dict[node_name]['partitions'].append(partition)
                    # Update the partitions qualifier by creating a new list
                    new_qualifiers = []
                    for q in nodes_dict[node_name]['qualifiers']:
                        if q.key == 'partitions':
                            # Create a new QualifierInput with updated value
                            new_qualifiers.append(
                                QualifierInput(key="partitions", value=','.join(nodes_dict[node_name]['partitions']))
                            )
                        else:
                            new_qualifiers.append(q)
                    nodes_dict[node_name]['qualifiers'] = new_qualifiers
        
        return list(nodes_dict.values())


    def list_user_queue(self) -> List[Dict]:
        """List jobs in the user's queue or all jobs using squeue.
        This method queries the Slurm workload manager to retrieve information about
        jobs in the queue. It can be configured to show only the current user's jobs
        or all jobs in the system.
        Args:
            all (bool, optional): If True, list all jobs in the queue regardless of user.
                If False, list only jobs belonging to the current user (determined by
                the USER environment variable). Defaults to False.
        Returns:
            List[Dict]: A list of dictionaries, where each dictionary represents a job
                with the following keys:
                - 'job_id' (str): The unique job identifier
                - 'state' (str): The current state of the job (e.g., PENDING, RUNNING)
                - 'name' (str): The name of the job
                - 'user' (str): The username of the job owner
                - 'nodelist' (str): The list of nodes assigned to the job
                - 'comment' (Dict[str, str]): Parsed comment field from the job
        Raises:
            RuntimeError: If the squeue command fails to execute successfully.
        Example:
            >>> jobs = self.list_user_queue()
            >>> for job in jobs:
            ...     print(f"Job {job['job_id']}: {job['state']}")
            >>> all_jobs = self.list_user_queue(all=True)
        """
        """List jobs in the user's queue using squeue."""
        user_option = ["-u", os.getenv("USER")] if not all else []
        result = subprocess.run(
            ["squeue", "-h", "-o", "%i|%T|%j|%u|%N|%k"] + user_option,
            capture_output=True,
            text=True,
        )
        
        if result.returncode != 0:
            raise RuntimeError(f"Failed to list user queue: {result.stderr}")
        
        def parse_comment(comment_str: str) -> List[str]:
            """Parse comment string into a list of comma-separated strings."""
            if not comment_str or comment_str == "(null)":
                return []
            
            # Split by comma and strip whitespace from each entry
            return [entry.strip() for entry in comment_str.split(',') if entry.strip()]
        
        jobs = []
        for line in result.stdout.strip().split('\n'):
            if not line:
                continue
            
            parts = line.split('|')
            if len(parts) < 6:
                continue
            
            job_id = parts[0]
            state = parts[1]
            name = parts[2]
            user = parts[3]
            node_list = parts[4]
            comment = parse_comment(parts[5])
            
            jobs.append({
                'job_id': job_id,
                'state': state,
                'name': name,
                'user': user,
                'nodelist': node_list,
                'comment': comment,
            })
        
        return jobs
    
    
    def read_log(self, local_id: str) -> str:
        """Read the log file for a given job/pod."""
        log_path = f"slurm_{local_id}.out"
        try:
            with open(log_path, 'r') as f:
                return f.read()
        except FileNotFoundError:
            return f"Log file not found: {log_path}"
        except Exception as e:
            return f"Error reading log file: {e}"


    def run_job(       
        self,
        context: "ArkitektContext",
        flavour: Flavour,
        image_url : str,
        comment: Dict[str, str],
        environment: Dict[str, str],
        client_token: str,
        caddy_url : str ,
        flavour_params: Dict[str, str],
        timeout: int = 300,
        ) -> Job:
        """
        This function does the heavy lifting!

        Given the flavour and the resources it needs to decide:
         - Which node selection to run on
         - How to run the apptainer container with sbatch
         - What parameters to pass to sbatch
        """
        
        def do_complicated_selection_logic(context: ArkitektContext) -> (Optional[str], Optional[str], Optional[str]):
            """ This function decides on which node and with which gres to run the job.
                It also constructs the command to run inside the apptainer container.
            """
            docker_inspect_workdir = subprocess.run(["srun", "-n", "1", "apptainer", "--silent", "exec", "docker://quay.io/skopeo/stable:latest", "skopeo", "inspect", "--tls-verify=false", "--config", "--format='{{ .Config.WorkingDir }}'", f"docker://{flavour.image.image_string}"], text=True, capture_output=True)
            print("Docker inspect working dir:", docker_inspect_workdir.stdout)
                        
            nodelist = ["maxg06"]  # Placeholder for node selection logic
            partition = ["gpu"]  # Placeholder for partition selection logic
            gres = ["gpu:1"]  # Placeholder for gres selection logic
            
            command = [ # Placeholder for command construction logic
                "apptainer",
                "exec",
                # Make the container filesystem writable using overlay on local scratch
                # This allows writes anywhere in the container without modifying the image
                "--overlay",
                "/fast/project/PG_GW_Schmidt_OpenUC2/.apptainer_overlay",
                # This is a bit hacky but we get the working dir from docker inspect
                "--pwd",
                str(docker_inspect_workdir.stdout.replace("'","").replace("\n","")),
                # We need to fix some issues with SSL certificates inside the container
                # So we bind mount the host's certs into the container
                "--env",
                "SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt",
                "--bind",
                "/etc/pki/tls/certs/ca-bundle.crt:/etc/ssl/certs/ca-certificates.crt",
                # Insert logic here to either use --nv or --rocm based on GPU flavour
                "--nv",
                # The docker image to run
                "docker://"+flavour.image.image_string,
                # The command we run inside the container
                "arkitekt-next",
                "run",
                "prod",
                "--url",
                f"{context.endpoint_url}",
                f"{'--token' if client_token else ''}",
                f"{client_token if client_token else ''}",
            ]        
            comment = [ME]
            return nodelist, partition, gres, command, comment

        nodelist, partition, gres, command, comment = do_complicated_selection_logic(context)

        sbatch_args = [
            "sbatch",
        ]
        
        # Set Apptainer cache directory
        sbatch_args.extend(["--export", "ALL,APPTAINER_TMPDIR=/fast/project/PG_GW_Schmidt_OpenUC2/.apptainer_tmp,APPTAINER_CACHEDIR=/fast/project/PG_GW_Schmidt_OpenUC2/.apptainer_cache"])
        
        if nodelist:
            sbatch_args.extend(["--nodelist", ",".join(nodelist)])
        if partition:
            sbatch_args.extend(["--partition", ",".join(partition)])
        if gres:
            sbatch_args.extend(["--gres", ",".join(gres)])
        if comment:
            sbatch_args.extend(["--comment", ",".join(comment)])
        if command:
            sbatch_args.extend(["--wrap", " ".join(command)])
            # TODO: Missing quotes around command?
       
        if DRYRUN:
            print("Not actually running but this would be the command:\n\n", " ".join(sbatch_args), "\n\n")
            print(sbatch_args)
            job = Job()
            job.id = "DRYRUN_JOB_ID"
            return job
        else:
            result = subprocess.run(
                sbatch_args, 
                capture_output=True, 
                text=True,
                timeout=timeout,
                )
        
            if result.returncode != 0:
                raise RuntimeError(f"Failed to submit job in {timeout} sec: {result.stderr}")
            
            # Extract job ID from "Submitted batch job 12345"
            job = Job()
            job.id = result.stdout.strip().split()[-1]
            return job
        
    
    def cancel_job(self, job_id: str) -> None:
        """Cancel a job given its job ID."""
        if DRYRUN:
            print(f"DRYRUN: Would cancel job {job_id}")
        else:
            result = subprocess.run(["scancel", job_id], capture_output=True, text=True)
            if result.returncode != 0:
                raise RuntimeError(f"Failed to cancel job {job_id}: {result.stderr}")
        

def _params_from_flavour(flavour: ListFlavour) -> Dict[str, str]:
    """ This function returns additional parameters needed to run
        the container with a flavour.
    """
    params: Dict[str, str] = {}
    return params


@context
@dataclass
class ArkitektContext:
    backend: Backend
    manager: SlurmClient
    instance_id: str
    endpoint_url: str
    gateway: str = field(default=ARKITEKT_GATEWAY)
    network: str = field(default=ARKITEKT_NETWORK)
    resources: List[Resource] = field(default_factory=list)


@startup
async def on_startup(instance_id: str) -> ArkitektContext:
    """ A startup function that runs when the actor starts up."""
    print("Starting up")

    backend = await adeclare_backend(instance_id=instance_id, name="MDC-Slurm-Apptainer", kind="slurm-apptainer")

    slurm_client = SlurmClient()
    slurm_nodes = slurm_client.list_resources()
    
    print(f"Found {len(slurm_nodes)} Slurm nodes")
    
    # Declare all resources in parallel to avoid timeout
    print("Declaring resources in parallel...")
    resource_tasks = [
        adeclare_resource(
            local_id=node_info['local_id'],
            backend=backend.id,
            name=node_info['name'],
            qualifiers=node_info['qualifiers']
        )
        for node_info in slurm_nodes
    ]
    resources = await asyncio.gather(*resource_tasks)
    print(f"Successfully declared {len(resources)} resources")

    return ArkitektContext(
        manager=slurm_client,
        endpoint_url=os.getenv("ARKITEKT_URL", "go.arkitekt.live"),
        gateway=ARKITEKT_GATEWAY,
        network=ARKITEKT_NETWORK,
        backend=backend,
        instance_id=instance_id,
        resources=resources,
    )
    

@register
def move(pod: Pod, target: Resource) -> Pod:
    """
    Doesn't move the container, rather than restarts it somewhere else
    """
    raise NotImplementedError("Pod migration is not yet supported for Slurm-Apptainer backend")
    pass


@background
def container_checker(context: ArkitektContext) -> None: # @jhnnsrs When we use this to not only check the container maybe update is a better name
    """ A background function that runs in the background.

    It checks for containers that are no longer pods and updates their status.
    If a container is no longer a pod, it stops and removes it, to ensure that the pod is not running anymore.
    

    """
    print("Checking the status of containers in the background")

    pod_status: Dict[str, str] = {}
    
    node_status: Dict[str, str] = {}

    while True:
        print("Checking containers...")
        # SQUEUE UPDATING STATUS FOR ALL PODS RUNNING ON THIS INSTANCE
        manager = context.manager

        my_jobs = []
        jobs = manager.list_user_queue()
        for job in jobs:
            if ME not in job['comment']:
                continue
            my_jobs.append(job)

        for job in my_jobs:
            old_status = pod_status.get(job['job_id'], None)
            if job['state'] != old_status:
                
                try:
                    pod = my_pod_at(context.instance_id, job['job_id'])
                except Exception as e:
                    print("Error getting pod", e)
                    print("Job is not a pod anymore, removing", job['job_id'])
                    manager.cancel_job(job['job_id'])
                    continue
                
                # Get the appropriate pod status, default to UNKOWN for unmapped statuses
                new_pod_status = pod_status_mapping.get(job['state'], PodStatus.UNKOWN)
                
                p = update_pod(
                    local_id=job['job_id'],
                    status=new_pod_status,
                    instance_id=context.instance_id,
                )

                pod_status[job['job_id']] = job['state']
                print(f"Updated Slurm Job Status: {old_status} -> {new_pod_status}")

                # TODO: Do we need to update the logs here?
                #
                # try:
                #     logs = container.logs(tail=60)
                #     dump_logs(p.id, logs.decode("utf-8")) # TODO: figure out
                # except Exception as e:
                #     print("Error getting container logs", e)
                      
        # TODO: NODE STATUS UPDATER
        #
        # run sinfo to get the available nodes
        # for node in resources:       
        #   if node has change
        #       update_node(node_id, status)        

        koil.sleep(5)


@register
def refresh_logs(context: ArkitektContext, pod: Pod) -> Pod:
    """
    Refreshes the logs of a pod by getting the logs from the container and updating the logs of the pod.
    """
    printf("Refreshing log of {pod.pod_id}")
    logs = context.manager.read_log(pod.pod_id)
    dump_logs(pod.id, logs.decode("utf-8"))
    return pod


@register
def restart(pod: Pod, context: ArkitektContext) -> Pod:
    """
    Restarts a pod by stopping and starting it again.
    """
    raise NotImplementedError("Pod restart is not yet supported for Slurm-Apptainer backend")
    pass


@register
def stop(pod: Pod, context: ArkitektContext) -> Pod:
    """
    Stops a pod by stopping and does not start it again.
    """
    context.manager.cancel_job(pod.local_id)
    return pod


@register
def remove(pod: Pod, context: ArkitektContext) -> Pod:
    """
    Remove a pod by stopping and removing it.
    This pod will not be able to be started again.
    """
    stop(pod, context)
    delete_pod(pod.id)
    return pod


@register 
def auto_install(context: ArkitektContext, definition: Definition) -> Pod:
    raise NotImplementedError("Auto-install is not yet supported for Slurm-Apptainer backend")

    flavours = list_flavours(
        filters=FlavourFilter(hasDefinitions=[definition.id]),
        order=FlavourOrder(releasedAt=Ordering.DESC),
    )

    if not flavours:
        print("No flavours found for definition", definition.id)
        return

    flavour = flavours[0]

    print("Found flavour", flavour.id)
    
    print("Deploying flavour", flavour.id)
    
    flavour = get_flavour(flavour.id)
    
    pod = deploy_flavour(flavour, context)
    return pod


# TODO: @jhnnsrs I don't have a way to pass a resource yet
@register
def deploy_flavour(flavour: Flavour, context: ArkitektContext) -> Pod:
    """
    Deploys a specific flavour of an App on the MDC-Cluster.
    """

    manager: SlurmClient = context.manager
    caddy_url = context.gateway
    network = context.network

    # run sinfo to get the available nodes
    # list of nodes
    # sleect best based on selector and qualifiers
    
    release = flavour.release

    progress(0)

    print(flavour.requirements)

    print(
        [Requirement(**req.model_dump()) for req in flavour.requirements]
    )

    client = create_client(
        manifest=ManifestInput(
            identifier=release.app.identifier,
            version=release.version,
            scopes=flavour.manifest["scopes"],
            requirements=[Requirement(**req.model_dump()) for req in flavour.requirements],
            publicSources=[
                PublicSourceInput(kind=PublicSourceKind.GITHUB, url=flavour.repo.url)
            ]
        ),   
    )

    # Comment: With slurm we could pull to some shared storage like scratch if we want to
    #           but for now we just run on the node which includes pulling the image 
    #
    # # Track progress of each layer and global GB info
    # layer_progress = {}
    # last_update = time.time()
    # current_status = ""
    # status_updates = 5
    
    # progress(10, "Pulling image")
    # for line in docker.api.pull(flavour.image.image_string, stream=True, decode=True):
    #     if 'id' in line and 'progress' in line:
    #         # Update progress based on pull status
    #         progress_detail = line.get('progressDetail', {})
    #         if progress_detail and 'current' in progress_detail and 'total' in progress_detail:
    #             layer_id = line['id']
    #             layer_progress[layer_id] = (progress_detail['current'] / progress_detail['total']) * 100
    #             avg_progress = int(sum(layer_progress.values()) / len(layer_progress)) // 2
                
    #             # Extract GB info without progress symbols
    #             progress_str = line.get('progress', '')
    #             progress_str = progress_str.replace('\[', '').replace('>', '').replace('\]', '').replace('=', '')
    #             gb_info = ' '.join(word for word in progress_str.split() if 'GB' in word)
                
    #             current_status = f"Pulling: {line.get('status', '')}"
    #             if gb_info:
    #                 current_status += f" - {gb_info}"
                
    #             # Only update progress every 10 seconds
    #             if time.time() - last_update >= status_updates:
    #                 progress(avg_progress, current_status)
    #                 last_update = time.time()
                    
    #     elif 'status' in line:
    #         current_status = f"Status: {line['status']}"
    #         if time.time() - last_update >= status_updates:
    #             progress(30, current_status)
    #             last_update = time.time()

    # progress(60, "Pulled image")

    deployment = create_deployment(
        flavour=flavour,
        instance_id=context.instance_id,
        local_id=flavour.image.image_string,
        # last_pulled=datetime.datetime.now(),
    )
    progress(70, "Starting container")

    flavour_params = _params_from_flavour(flavour)

    job = manager.run_job(
        context=context,
        flavour=flavour,
        image_url =flavour.image.image_string,
        comment={
            "arkitekt.live.kabinet": ME,
            "arkitekt.live.kabinet.deployment": deployment.id,
            },
        environment={
            "FAKTS_TOKEN": client.token,
            },
        client_token=client.token,
        caddy_url=caddy_url,
        flavour_params=flavour_params,
    )

    # print(
    #     "Deployed container on network",
    #     network,
    #     client.token,
    #     caddy_url,
    #     container.name,
    # )

    progress(90)

    z = create_pod(
        deployment=deployment,
        instance_id=context.instance_id,
        local_id=job.id,
        client_id=client.oauth2_client.client_id,
        resource=job.resource,
    )

    return z


@register
def deploy(release: Release, context: ArkitektContext) -> Pod:
    """
    Deploys an App on the MDC Cluster.
    """

    manager: SlurmClient = context.manager
    caddy_url = context.gateway
    network = context.network

    # run sinfo to get the available nodes
    # list of nodes
    # sleect best based on selector and qualifiers
    
    flavour = release.flavours[0]

    progress(0)

    print(flavour.requirements)

    print(
        [Requirement(**req.model_dump()) for req in flavour.requirements]
    )

    client = create_client(
        manifest=ManifestInput(
            identifier=release.app.identifier,
            version=release.version,
            scopes=flavour.manifest["scopes"],
            requirements=[Requirement(**req.model_dump()) for req in flavour.requirements],
            publicSources=[
                PublicSourceInput(kind=PublicSourceKind.GITHUB, url=flavour.repo.url)
            ]
        ),   
    )

    # Comment: With slurm we could pull to some shared storage like scratch if we want to
    #           but for now we just run on the node which includes pulling the image 
    #
    # # Track progress of each layer and global GB info
    # layer_progress = {}
    # last_update = time.time()
    # current_status = ""
    # status_updates = 5
    
    # progress(10, "Pulling image")
    # for line in docker.api.pull(flavour.image.image_string, stream=True, decode=True):
    #     if 'id' in line and 'progress' in line:
    #         # Update progress based on pull status
    #         progress_detail = line.get('progressDetail', {})
    #         if progress_detail and 'current' in progress_detail and 'total' in progress_detail:
    #             layer_id = line['id']
    #             layer_progress[layer_id] = (progress_detail['current'] / progress_detail['total']) * 100
    #             avg_progress = int(sum(layer_progress.values()) / len(layer_progress)) // 2
                
    #             # Extract GB info without progress symbols
    #             progress_str = line.get('progress', '')
    #             progress_str = progress_str.replace('\[', '').replace('>', '').replace('\]', '').replace('=', '')
    #             gb_info = ' '.join(word for word in progress_str.split() if 'GB' in word)
                
    #             current_status = f"Pulling: {line.get('status', '')}"
    #             if gb_info:
    #                 current_status += f" - {gb_info}"
                
    #             # Only update progress every 10 seconds
    #             if time.time() - last_update >= status_updates:
    #                 progress(avg_progress, current_status)
    #                 last_update = time.time()
                    
    #     elif 'status' in line:
    #         current_status = f"Status: {line['status']}"
    #         if time.time() - last_update >= status_updates:
    #             progress(30, current_status)
    #             last_update = time.time()

    # progress(60, "Pulled image")

    deployment = create_deployment(
        flavour=flavour,
        instance_id=context.instance_id,
        local_id=flavour.image.image_string,
        # last_pulled=datetime.datetime.now(),
    )
    progress(70, "Starting container")

    flavour_params = _params_from_flavour(flavour)

    job = manager.run_job(
        context=context,
        flavour=flavour,
        image_url=flavour.image.image_string,
        comment={
            "arkitekt.live.kabinet": ME,
            "arkitekt.live.kabinet.deployment": deployment.id,
            },
        environment={
            "FAKTS_TOKEN": client.token,
            },
        client_token=client.token,
        caddy_url=caddy_url,
        flavour_params=flavour_params,
    )

    # print(
    #     "Deployed container on network",
    #     network,
    #     client.token,
    #     caddy_url,
    #     container.name,
    # )

    progress(90)

    z = create_pod(
        deployment=deployment,
        instance_id=context.instance_id,
        local_id=job.id,
        client_id=client.oauth2_client.client_id,
        resource=job.resource,
    )

    return z