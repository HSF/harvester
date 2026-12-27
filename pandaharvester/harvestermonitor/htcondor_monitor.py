import json
import time
from concurrent.futures import ThreadPoolExecutor as Pool

from pandaharvester.harvesterconfig import harvester_config
from pandaharvester.harvestercore import core_utils
from pandaharvester.harvestercore.pilot_errors import PilotErrors
from pandaharvester.harvestercore.plugin_base import PluginBase
from pandaharvester.harvestercore.work_spec import WorkSpec
from pandaharvester.harvestercore.worker_errors import WorkerErrors
from pandaharvester.harvestermisc.htcondor_utils import (
    CondorJobQuery,
    condor_job_id_from_workspec,
    get_host_batchid_map,
    remove_workers,
)
from pandaharvester.harvestermonitor.monitor_common import get_payload_errstr_from_ec

# logger
baseLogger = core_utils.setup_logger("htcondor_monitor")


# Native HTCondor job status map
CONDOR_JOB_STATUS_MAP = {
    "1": "idle",
    "2": "running",
    "3": "removed",
    "4": "completed",
    "5": "held",
    "6": "transferring_output",
    "7": "suspended",
}


# Condor jobs held with these reasons should be killed
TO_KILL_HOLD_REASONS = [
    "Job not found",
    "Failed to start GAHP",
]


# pilot error object
PILOT_ERRORS = PilotErrors()


# Check one worker
def _check_one_worker(workspec, job_ads_all_dict, held_to_kill_list, cancel_unknown=False, held_timeout=3600, payload_type=None):
    # Make logger for one single worker
    tmpLog = core_utils.make_logger(baseLogger, f"workerID={workspec.workerID}", method_name="_check_one_worker")
    # Initialize newStatus
    newStatus = workspec.status
    errStr = ""
    try:
        job_ads_dict = job_ads_all_dict[condor_job_id_from_workspec(workspec)]
    except KeyError:
        got_job_ads = False
    except Exception as e:
        got_job_ads = False
        tmpLog.error(f"With error {e}")
    else:
        got_job_ads = True
    # Parse job ads
    if got_job_ads:
        # Check JobStatus
        try:
            batchStatus = str(job_ads_dict["JobStatus"])
        except KeyError:
            # Propagate native condor job status as unknown
            workspec.nativeStatus = "unknown"
            if cancel_unknown:
                newStatus = WorkSpec.ST_cancelled
                errStr = f"cannot get JobStatus of job submissionHost={workspec.submissionHost} batchID={workspec.batchID}. Regard the worker as canceled"
                tmpLog.error(errStr)
            else:
                newStatus = None
                errStr = f"cannot get JobStatus of job submissionHost={workspec.submissionHost} batchID={workspec.batchID}. Skipped"
                tmpLog.warning(errStr)
        else:
            # Try to get LastJobStatus
            lastBatchStatus = str(job_ads_dict.get("LastJobStatus", ""))
            # Set batchStatus if lastBatchStatus is terminated status
            if (lastBatchStatus in ["3", "4"] and batchStatus not in ["3", "4"]) or (lastBatchStatus in ["4"] and batchStatus in ["3"]):
                batchStatus = lastBatchStatus
                tmpLog.warning(
                    f"refer to LastJobStatus={lastBatchStatus} as new status of job submissionHost={workspec.submissionHost} batchID={workspec.batchID} "
                    f"to avoid reversal in status (Jobstatus={job_ads_dict['JobStatus']})"
                )
            # Propagate native condor job status
            workspec.nativeStatus = CONDOR_JOB_STATUS_MAP.get(batchStatus, "unexpected")
            if batchStatus in ["2", "6"]:
                # 2 running, 6 transferring output
                newStatus = WorkSpec.ST_running
            elif batchStatus in ["1", "7"]:
                # 1 idle, 7 suspended
                if job_ads_dict.get("JobStartDate"):
                    newStatus = WorkSpec.ST_idle
                else:
                    newStatus = WorkSpec.ST_submitted
            elif batchStatus in ["3"]:
                # 3 removed
                if not errStr:
                    errStr = f"Condor HoldReason: {job_ads_dict.get('LastHoldReason')} ; Condor RemoveReason: {job_ads_dict.get('RemoveReason')} "
                newStatus = WorkSpec.ST_cancelled
            elif batchStatus in ["5"]:
                # 5 held
                hold_reason = job_ads_dict.get("HoldReason")
                errStr = f"Condor HoldReason: {hold_reason} "
                if hold_reason in TO_KILL_HOLD_REASONS or int(time.time()) - int(job_ads_dict.get("EnteredCurrentStatus", 0)) > held_timeout:
                    # Kill the job if held too long or other reasons; killed in bulk afterwards
                    if hold_reason in TO_KILL_HOLD_REASONS:
                        tmpLog.debug(f"to kill job submissionHost={workspec.submissionHost} batchID={workspec.batchID} due to HoldReason: {hold_reason}")
                    else:
                        tmpLog.debug(f"to kill job submissionHost={workspec.submissionHost} batchID={workspec.batchID} due to held too long")
                    held_to_kill_list.append(workspec)
                    newStatus = WorkSpec.ST_cancelled
                    errStr += " ; Worker canceled by harvester due to held too long or not found"
                    # Mark the PanDA job as closed instead of failed
                    workspec.set_pilot_closed()
                    tmpLog.debug("Called workspec set_pilot_closed")
                else:
                    if job_ads_dict.get("JobStartDate"):
                        newStatus = WorkSpec.ST_idle
                    else:
                        newStatus = WorkSpec.ST_submitted
            elif batchStatus in ["4"]:
                # 4 completed
                try:
                    payloadExitCode_str = str(job_ads_dict["ExitCode"])
                    payloadExitCode = int(payloadExitCode_str)
                except KeyError:
                    errStr = f"cannot get ExitCode of job submissionHost={workspec.submissionHost} batchID={workspec.batchID}. Regard the worker as failed"
                    tmpLog.warning(errStr)
                    newStatus = WorkSpec.ST_failed
                except ValueError:
                    errStr = (
                        f"got invalid ExitCode {payloadExitCode_str} of job submissionHost={workspec.submissionHost} batchID={workspec.batchID}. "
                        "Regard the worker as failed"
                    )
                    tmpLog.warning(errStr)
                    newStatus = WorkSpec.ST_failed
                else:
                    # Propagate condor return code
                    workspec.nativeExitCode = payloadExitCode
                    if payloadExitCode == 0:
                        # Payload should return 0 after successful run
                        newStatus = WorkSpec.ST_finished
                    else:
                        # Other return codes are considered failed
                        newStatus = WorkSpec.ST_failed
                        errStr = ""
                        if payload_type:
                            errStr = get_payload_errstr_from_ec(payload_type, payloadExitCode)
                        if not errStr:
                            errStr = f"Payload execution error: returned non-zero {payloadExitCode}"
                        tmpLog.debug(errStr)
                        # Map return code to Pilot error code
                        reduced_exit_code = payloadExitCode // 256 if (payloadExitCode % 256 == 0) else payloadExitCode
                        pilot_error_code, pilot_error_diag = PILOT_ERRORS.convertToPilotErrors(reduced_exit_code)
                        if pilot_error_code is not None:
                            workspec.set_pilot_error(pilot_error_code, pilot_error_diag)
                    tmpLog.info(f"Payload return code = {payloadExitCode}")
            else:
                errStr = (
                    f"cannot get reasonable JobStatus of job submissionHost={workspec.submissionHost} batchID={workspec.batchID}. "
                    "Regard the worker as failed by default"
                )
                tmpLog.error(errStr)
                newStatus = WorkSpec.ST_failed
            tmpLog.info(f"submissionHost={workspec.submissionHost} batchID={workspec.batchID} : batchStatus {batchStatus} -> workerStatus {newStatus}")
    else:
        # Propagate native condor job status as unknown
        workspec.nativeStatus = "unknown"
        if cancel_unknown:
            errStr = f"condor job submissionHost={workspec.submissionHost} batchID={workspec.batchID} not found. Regard the worker as canceled by default"
            tmpLog.error(errStr)
            newStatus = WorkSpec.ST_cancelled
            tmpLog.info(f"submissionHost={workspec.submissionHost} batchID={workspec.batchID} : batchStatus 3 -> workerStatus {newStatus}")
        else:
            errStr = f"condor job submissionHost={workspec.submissionHost} batchID={workspec.batchID} not found. Skipped"
            tmpLog.warning(errStr)
            newStatus = None
    # Set supplemental error message
    error_code = None
    if errStr:
        # Check if the error message matches any known patterns
        error_code = WorkerErrors.htcondor_message_pattern_handler.get_error_code(errStr)
        if error_code is None:
            # If no pattern matched, use a general error code
            error_code = WorkerErrors.error_codes.get("GENERAL_ERROR")
        tmpLog.debug(f"errorCode={error_code} errorDiag={errStr}")
    else:
        # No error string; set to succeeded
        error_code = WorkerErrors.error_codes.get("SUCCEEDED")
    workspec.set_supplemental_error(error_code=error_code, error_diag=errStr)
    # Return
    return (newStatus, errStr)


# Kill held condor jobs in bulk per submissionHost
def _kill_held_jobs(workspec_list):
    tmpLog = core_utils.make_logger(baseLogger, method_name="_kill_held_jobs")
    ret_map = remove_workers(workspec_list)
    for workspec in workspec_list:
        is_ok, err_str = ret_map.get(condor_job_id_from_workspec(workspec), (False, "not in return map"))
        if is_ok:
            tmpLog.info(f"killed held job workerID={workspec.workerID} submissionHost={workspec.submissionHost} batchID={workspec.batchID}")
        else:
            tmpLog.error(f"cannot kill held job workerID={workspec.workerID} submissionHost={workspec.submissionHost} batchID={workspec.batchID} ; {err_str}")


# monitor for HTCONDOR batch system
class HTCondorMonitor(PluginBase):
    # constructor
    def __init__(self, **kwarg):
        PluginBase.__init__(self, **kwarg)
        extra_plugin_configs = {}
        try:
            extra_plugin_configs = harvester_config.master.extraPluginConfigs["HTCondorMonitor"]
        except AttributeError:
            pass
        except KeyError:
            pass
        # number of processes to use for checking workers
        self.nProcesses = getattr(self, "nProcesses", 4)
        # whether to cancel unknown workers
        self.cancelUnknown = getattr(self, "cancelUnknown", False)
        self.cancelUnknown = bool(self.cancelUnknown)
        # whether to keep workers of unknown state past checkTimeout instead of killing them
        self.preserveUnknownWorkers = bool(getattr(self, "preserveUnknownWorkers", False))
        # timeout for held condor jobs in seconds
        self.heldTimeout = getattr(self, "heldTimeout", 3600)
        # whether to use condor history
        self.useCondorHistory = getattr(self, "useCondorHistory", True)
        if extra_plugin_configs.get("use_condor_history") is False:
            self.useCondorHistory = False
        # max age of workers in seconds (since last status update) that are allowed to queyr with condor history
        self.useCondorHistoryMaxAge = getattr(self, "useCondorHistoryMaxAge", 7200)
        # submission hosts
        self.submissionHost_list = getattr(self, "submissionHost_list", [])
        # condor host config files
        self.condorHostConfig_list = getattr(self, "condorHostConfig_list", [])
        # payload type
        self.payloadType = getattr(self, "payloadType", None)
        # condor constraint selecting the workers of the queue that can still start; they are counted in the schedd when it is set
        self.waitingWorkersConstraint = getattr(self, "waitingWorkersConstraint", None)

    # check workers
    def check_workers(self, workspec_list):
        # Make logger for batch job query
        tmpLog = self.make_logger(baseLogger, "batch job query", method_name="check_workers")
        tmpLog.debug("start")

        # Query submission hosts in parallel; result of a host is its job ads dict or the exception
        def _query_host(host_item):
            submissionHost, batchIDs_dict = host_item
            try:
                return CondorJobQuery(id=submissionHost).get_all(
                    batchIDs_dict=batchIDs_dict, useCondorHistory=self.useCondorHistory, useCondorHistoryMaxAge=self.useCondorHistoryMaxAge
                )
            except Exception as e:
                return e

        job_ads_all_dict = {}
        with Pool(self.nProcesses) as _pool:
            for host_ret in _pool.map(_query_host, get_host_batchid_map(workspec_list).items()):
                if isinstance(host_ret, Exception):
                    ret_err_str = f"Condor query failed; worker states unchanged: {host_ret.__class__.__name__}: {host_ret}"
                    tmpLog.error(ret_err_str)
                    return False, ret_err_str
                job_ads_all_dict.update(host_ret)
            # Check for all workers
            held_to_kill_list = []
            retList = list(
                _pool.map(
                    lambda _x: _check_one_worker(
                        _x, job_ads_all_dict, held_to_kill_list, cancel_unknown=self.cancelUnknown, held_timeout=self.heldTimeout, payload_type=self.payloadType
                    ),
                    workspec_list,
                )
            )
        # kill held jobs
        if held_to_kill_list:
            _kill_held_jobs(held_to_kill_list)
        tmpLog.debug("done")
        return True, retList

    # submission hosts of the plugin configuration
    def get_submission_hosts(self):
        """
        Submission hosts given by submissionHost_list and by the files of condorHostConfig_list, and the errors met reading those files
        """
        submission_host_set = set(self.submissionHost_list)
        err_list = []
        for condorHostConfig in self.condorHostConfig_list:
            try:
                with open(condorHostConfig, "r") as f:
                    condor_host_config_map = json.load(f)
                for _schedd, _cm in condor_host_config_map.items():
                    submission_host_set.add(f"{_schedd},{_cm['pool']}")
            except Exception as e:
                err_list.append(f"failed to parse condorHostConfig {condorHostConfig}; {e.__class__.__name__}: {e}")
        return submission_host_set, err_list

    # count waiting workers in the schedd
    def count_waiting_workers(self):
        """
        Number of jobs waiting in the schedd that meet waitingWorkersConstraint, or None when it is not configured.
        Read from the schedd at the call, without the cache. The local schedd is read when no submission host is configured.
        An exception is raised when any submission host cannot be read, since a partial count would be too low.
        """
        if not self.waitingWorkersConstraint:
            return None
        submission_host_set, err_list = self.get_submission_hosts()
        if err_list:
            raise RuntimeError("; ".join(err_list))
        return sum(CondorJobQuery(id=submissionHost).count_waiting_jobs(self.waitingWorkersConstraint) for submissionHost in submission_host_set or {"LOCAL"})

    # report updated workers info to monitor to check
    def report_updated_workers(self, time_window):
        """
        Generate (workerID, timestamp) of workers whose condor job changed status within time_window, submission host by host.
        Raise at the end if failed to get jobs on any submission host, so that the caller takes the workers got but knows the report incomplete
        """
        # Make logger for batch job query
        tmpLog = self.make_logger(baseLogger, method_name="report_updated_workers")
        tmpLog.debug("start")
        # Get now timestamp
        timeNow = time.time()
        # Set of submission hosts
        submission_host_set, err_list = self.get_submission_hosts()
        for err_str in err_list:
            tmpLog.error(err_str)
        # Loop over submissionHost and get all jobs
        n_workers = 0
        failed_host_list = []
        for submissionHost in submission_host_set:
            try:
                job_ads_all_dict = CondorJobQuery(id=submissionHost).get_all(allJobs=True, to_update_cache=True)
            except Exception as e:
                failed_host_list.append(submissionHost)
                tmpLog.error(f"failed to get condor jobs on {submissionHost} ; {e.__class__.__name__}: {e}")
                continue
            tmpLog.debug(f"got information of condor jobs on {submissionHost}")
            # workers whose condor job changed status within the time window
            for job_ads in job_ads_all_dict.values():
                job_EnteredCurrentStatus = job_ads.get("EnteredCurrentStatus")
                workerid = job_ads.get("harvesterWorkerID")
                if job_EnteredCurrentStatus is None or job_EnteredCurrentStatus <= timeNow - time_window or workerid is None:
                    continue
                n_workers += 1
                tmpLog.debug(f"workerID={workerid} got batchStatus={job_ads.get('JobStatus')} at ts={job_EnteredCurrentStatus}")
                yield (int(workerid), job_EnteredCurrentStatus)
        tmpLog.debug(f"got {n_workers} workers")
        if failed_host_list:
            raise RuntimeError(f"failed to get condor jobs on {','.join(sorted(failed_host_list))}")
        tmpLog.debug("done")
