from __future__ import annotations

import json
import os
import traceback
from dataclasses import dataclass
from time import sleep
from typing import TypedDict

import pandas as pd
import requests
from requests import utils as requests_utils
from requests.cookies import RequestsCookieJar

from orcha.common.modules.web import RestEntity, RestSource
from orcha.core.module_base import (
    PythonSource,
)
from orcha.core.tasks import RunItem

#######################################################################
# Dataclasses
#######################################################################

@dataclass
class TeamMemberRecords:
    sitepass_id: int
    username: str
    first_name: str
    last_name: str
    primary_email: str
    primary_mobile: str | None
    tracking_status_name: str
    emergency_response_roles: str
    role_title: str


#######################################################################
# General Functions
#######################################################################

def _inx_sp_request(api_key: str, url: str):
    r = requests.get(
        url=url,
        headers={'x-api-key': api_key}
    )

    if r.status_code != 200:
        raise requests.HTTPError(f'API call failed, non 200 response: {r.status_code} ({r.text})', response=r)

    return r

def _inx_sp_api_call(api_key: str, base_url: str, endpoint: str, next_index = 0, query_params = {}) -> list[dict] | dict | None:
    if endpoint[0] != '/':
        raise ValueError('Endpoint must start with a leading /')
    # Limit to 100 records per page to avoid timeouts
    # that were happening with 200 records per page
    query_string = '&'.join([f'{k}={v}' for k, v in query_params.items()])
    if query_string != '':
        query_string = f'{query_string}&'
    url = f'{base_url}{endpoint}?{query_string}limit=100&nextIndex={next_index}'
    r = _inx_sp_request(api_key, url)

    # Sitepass likes to throw 504s, so if we get one, wait 5 seconds then try again
    if r.status_code == 504:
        sleep(5)
        r = _inx_sp_request(api_key, url)

    if r.status_code != 200:
        raise requests.HTTPError(f'API call failed, non 200 response: {r.status_code} ({r.text})', response=r)

    data = r.json()['data']
    metadata = r.json().get('metadata', None)
    if metadata is not None:
        if metadata['currentPage'] < metadata['totalPages']:
            next_page = _inx_sp_api_call(
                api_key=api_key,
                base_url=base_url,
                endpoint=endpoint,
                next_index=metadata['nextIndex'],
                query_params=query_params
            )
            data += next_page

    return data


def _get_sitepass_creds(rest_entity: RestEntity) -> RequestsCookieJar:
    url = f'{rest_entity.url}/login'
    payload = json.dumps({
        'username': rest_entity.user_name,
        'password': rest_entity.password
    })
    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9,en-AU;q=0.8",
        "content-type": "application/json",
        "priority": "u=1, i",
        "sec-ch-ua": "\"Chromium\";v=\"124\", \"Microsoft Edge\";v=\"124\", \"Not-A.Brand\";v=\"99\"",
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": "\"Windows\"",
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin"
    }

    auth_creds: dict[str, str] = {}
    r = requests.post(url, headers=headers, data=payload, allow_redirects=True)

    if r.status_code != 200:
        raise requests.HTTPError(f'Failed to get Sitepass scrape credentials with status code {r.status_code}', response=r)
    if len(r.cookies) > 0:
        for c in r.cookies:
            auth_creds[c.name] = c.value or ''
    else:
        for pr in r.history:
            if len(pr.cookies) > 0:
                for c in pr.cookies:
                    auth_creds[c.name] = c.value or ''

    return requests_utils.cookiejar_from_dict(auth_creds)


def _get_worker_details(worker_id: str, api_key: str, base_url: str) -> pd.DataFrame:

    @dataclass
    class WorkerRaw():
        worker_id: str
        user_name: str
        first_name: str
        last_name: str
        contractor_id: str
        contractor_name: str
        workflow_status: str
        workflow_steps: list[dict]
        raw_json: dict

    @dataclass
    class ContractorDetails:
        contractor_id: str
        trading_name: str
        legal_business_name: str

    @dataclass
    class Resources():
        resource_id: str
        file_name: str
        file_size_in_kb: int
        file_type: str
        created: int
        url: str
        uploaded_by_id: str
        uploaded_by_first_name: str
        uploaded_by_last_name: str
        uploaded_by_email: str

        def as_dict(self):
            return {
                'resource_id': self.resource_id,
                'file_name': self.file_name,
                'file_size_in_kb': self.file_size_in_kb,
                'file_type': self.file_type,
                'created': self.created,
                'url': self.url,
                'uploaded_by_id': self.uploaded_by_id,
                'uploaded_by_first_name': self.uploaded_by_first_name,
                'uploaded_by_last_name': self.uploaded_by_last_name,
                'uploaded_by_email': self.uploaded_by_email
            }


    @dataclass
    class FieldItem():
        field_id: str
        name: str
        type: str
        value: str | None
        resources: list[Resources]

    @dataclass
    class SectionItem():
        section_id: str
        model_section_id: str
        name: str
        status: str | None
        fields: list[FieldItem]

    @dataclass
    class StepItem():
        step_id: str
        name: str
        status: str
        sections: list[SectionItem]

    @dataclass
    class WorkerItem():
        worker_id: str
        user_name: str
        first_name: str
        last_name: str
        workflow_status: str
        steps: list[StepItem]

        def returnable_dict(self):
            # return a flattened dict of the worker, all steps, all sections, all fields
            ret_val: list[dict] = []
            for step in self.steps:
                for section in step.sections:
                    for field in section.fields:
                        ret_val.append({
                            'worker_id': self.worker_id,
                            'user_name': self.user_name,
                            'first_name': self.first_name,
                            'last_name': self.last_name,
                            'contractor_id': contractor.contractor_id,
                            'contractor_name': contractor.trading_name,
                            'workflow_status': self.workflow_status,
                            'step_id': step.step_id,
                            'step_name': step.name,
                            'step_status': step.status,
                            'section_id': section.section_id,
                            'model_section_id': section.model_section_id,
                            'section_name': section.name,
                            'section_status': section.status,
                            'field_id': field.field_id,
                            'field_name': field.name,
                            'field_type': field.type,
                            'field_value': field.value,
                            # return the resources as a list of dicts
                            # as all data in a resource should be searalizable
                            'field_resources': [res.as_dict() for res in field.resources]
                        })
            return ret_val

    worker = _inx_sp_api_call(
        api_key=api_key,
        base_url=base_url,
        endpoint=f'/workers/{worker_id}'
    )

    if worker is None:
        raise ValueError('API Call failed')
    if not isinstance(worker, dict):
        raise TypeError('Worker must be a dict')
    if isinstance(worker, list):
        worker = worker[0]

    username = worker.get('primaryEmail', {}).get('contact', None)
    if username is None:
        username = worker.get('username', None)

    if username is None:
        raise ValueError(f'Worker {worker_id} has no username')

    contractor = ContractorDetails(
        contractor_id=worker.get('contractor', {}).get('id', ''),
        trading_name=worker.get('contractor', {}).get('tradingName', ''),
        legal_business_name=worker.get('contractor', {}).get('legalBusinessName', '')
    )

    worker = WorkerRaw(
        worker_id=worker['id'],
        user_name=username,
        first_name=worker['firstName'],
        last_name=worker['lastName'],
        contractor_id=contractor.contractor_id,
        contractor_name=contractor.trading_name,
        workflow_status=worker.get('tracking', {}).get('statusName', None),
        workflow_steps=worker.get('tracking', {}).get('workflowSteps', []),
        raw_json=worker
    )

    worker_item = WorkerItem(
        worker_id=worker.worker_id,
        user_name=worker.user_name,
        first_name=worker.first_name,
        last_name=worker.last_name,
        workflow_status=worker.workflow_status,
        steps=[]
    )

    if len(worker.workflow_steps) == 0:
        return pd.DataFrame(worker_item.returnable_dict())

    for record in worker.workflow_steps:
        step = StepItem(
            step_id=record['stepId'],
            name=record['displayTitle'],
            status=record['verificationStatus'],
            sections=[]
        )

        form = record.get('form')
        if not form:
            continue

        structure_sections = form['structure']['sections']
        model_sections = form['model'].get('sections', {})

        for section_key, sections in model_sections.items():
            for model_section in sections:
                # Example 'Worker Assessment - Pending' form
                # For some reason the model has a key that isn't
                # in the structure, so we need to skip it
                if section_key not in structure_sections:
                    continue
                structure_section = structure_sections[section_key]
                structure_fields = structure_section['fields']
                section = SectionItem(
                    section_id=section_key,
                    model_section_id=model_section['id'],
                    name=structure_section['title'],
                    status=model_section['status'] if 'status' in model_section else None,
                    fields=[]
                )
                # Explanation due to complexity.
                # Iterate over all model (value-containing) fields,
                for field in model_section['fields']:
                    for s_field in structure_fields:
                        # Get matching structure for that model field
                        if s_field['fieldKey'] == field['fieldKey']:
                            resources: list[Resources] = []
                            # Get the value IF we have a value
                            field_value = field['values'][0] if len(field['values']) > 0 else None
                            # Handle different field types as they have different structures
                            # e.g. this one needs to lookup the option value as the
                            # model value only contains as ID
                            if s_field['type'] in ['RADIO', 'SELECT_LIST']:
                                for option in s_field['options']:
                                    if str(option['optionKey']) == str(field_value):
                                        field_value = option['value']
                            if s_field['type'] == 'FILE_UPLOAD':
                                field_value = None
                                field_resources = field.get('resources', [])
                                for res in field_resources:
                                    uploaded_by = res.get('uploadedByAccount', {})
                                    resource = Resources(
                                        resource_id=res['id'],
                                        file_name=res['fileName'],
                                        file_size_in_kb=res['fileSizeInKB'],
                                        file_type=res['fileType'],
                                        created=res['created'],
                                        url=res['url'],
                                        uploaded_by_id=uploaded_by.get('id', None),
                                        uploaded_by_first_name=uploaded_by.get('firstName', None),
                                        uploaded_by_last_name=uploaded_by.get('lastName', None),
                                        uploaded_by_email=uploaded_by.get('primaryEmail', {}).get('contact', None)
                                    )
                                    resources.append(resource)
                            section.fields.append(FieldItem(
                                field_id=field['fieldKey'],
                                name=s_field['label'],
                                type=s_field['type'],
                                value=field_value,
                                resources=resources
                            ))
                            break
                step.sections.append(section)

        for structure_section in structure_sections.values():
            # if we don't have the section in the model, we need to add it with empty fields
            if str(structure_section['sectionKey']) not in model_sections:
                section = SectionItem(
                    section_id=structure_section['sectionKey'],
                    model_section_id='0',
                    name=structure_section['title'],
                    status=None,
                    fields=[]
                )
                for field in structure_section['fields']:
                    section.fields.append(FieldItem(
                        field_id=field['fieldKey'],
                        name=field['label'],
                        type=field['type'],
                        value=None,
                        resources=[]
                    ))
                step.sections.append(section)

        worker_item.steps.append(step)

    return pd.DataFrame(worker_item.returnable_dict())


def _get_workers(entity: SitepassApiEntity, run_item: RunItem | None = None):
    """
    Get all workers from the Sitepass API
    args:
        entity: PythonEntity - passed by the PythonSource
        run_item: RunItem - custom arg passed via kwargs from get()
    """
    # Using API Key set via environment variable
    # rather than from the entity
    team = _inx_sp_api_call(
        api_key=entity.api_key,
        base_url=entity.url,
        endpoint='/workers'
    )
    if team is None:
        raise ValueError('API Call failed')

    data = pd.DataFrame(columns=[
        'worker_id', 'user_name', 'first_name', 'last_name',
        'contractor_id', 'contractor_name',
        'workflow_status', 'step_id', 'step_name', 'step_status',
        'section_id', 'section_name',
        'field_id', 'field_name', 'field_type', 'field_value', 'field_resources',
        'model_section_id', 'section_status'
    ])

    count = 0
    error_count = 0
    for worker in team:
        count += 1
        try:
            sleep(0.1)
            worker_data = _get_worker_details(worker['id'], api_key=entity.api_key, base_url=entity.url)
            data = pd.concat([data, worker_data])
        except Exception as e:
            if error_count > 5:
                new_exception = RuntimeError('Sitepass worker details error limit reached')
                raise new_exception from e
            error_count += 1
            print(f'Error processing worker {worker.get("id")}: {type(e).__name__} - {e}')
            print(traceback.format_exc())
            disconnect_str = 'disconnected'
            if disconnect_str in str(e):
                if run_item:
                    run_item.set_status(
                        status='warn',
                        output={
                            f'worker_id: {worker.get("id")}': 'Worker disconnected'
                        }
                    )
            else:
                error_count += 1
                if run_item:
                    run_item.set_status(
                        status='warn',
                        output={
                            f'worker_id: {worker.get("id")}': str(e)
                        }
                    )

    if run_item:
        run_item.set_output(
            output={
                'worker_count': count,
                'error_count': error_count,
            },
            merge=True
        )

    return data.reset_index(drop=True)


def _parse_team_member_record(data: dict) -> TeamMemberRecords:
    # Basic fields
    sitepass_id = data.get("id")
    username = data.get("username")
    first_name = data.get("firstName")
    last_name = data.get("lastName")

    # Primary email
    primary_email = None
    pe = data.get("primaryEmail")
    if pe:
        primary_email = pe.get("contact")

    # Primary mobile, include country code if provided
    primary_mobile = None
    pm = data.get("primaryMobile")
    if pm:
        contact = pm.get("contact")
        extra = pm.get("contactExtra")
        if contact:
            if extra:
                # format like +61xxxxxxxxx
                prefix = ("+" + extra) if not extra.startswith("+") else extra
                # avoid duplicating + if contact already contains it
                primary_mobile = contact if contact.startswith("+") else f"{prefix}{contact}"
            else:
                primary_mobile = contact

    # Tracking status name
    tracking_status_name = None
    tracking = data.get("tracking")
    if tracking:
        tracking_status_name = tracking.get("statusName")

    # Emergency response roles: find category with "emergency" in title (case-insensitive)
    emergency_titles = []
    for cat in data.get("categories", []):
        title = (cat.get("title") or "").lower()
        if "emergency" in title:
            for sc in cat.get("subcategories", []):
                t = sc.get("title")
                if t:
                    emergency_titles.append(t)
    emergency_response_roles = ", ".join(emergency_titles)

    # Role title
    role_title = None
    role = data.get("role")
    if role:
        role_title = role.get("title")

    return TeamMemberRecords(
        sitepass_id=sitepass_id or 0,
        username=username or "None found",
        first_name=first_name or "None found",
        last_name=last_name or "None found",
        primary_email=primary_email or "None found",
        primary_mobile=primary_mobile,
        tracking_status_name=tracking_status_name or "None found",
        emergency_response_roles=emergency_response_roles,
        role_title=role_title or "None found",
    )


def _get_team_members(entity: SitepassApiEntity) -> pd.DataFrame:
    team = _inx_sp_api_call(
        api_key=entity.api_key,
        base_url=entity.url,
        endpoint='/team'
    )

    if team is None:
        raise ValueError('API Call failed')

    records = []
    for member in team:
        try:
            record = _parse_team_member_record(member)
            records.append(record)

        except Exception as e:
            print(f"Error parsing team member {member.get('id')}: {e}")

    df = pd.DataFrame(records)
    return df

#######################################################################
# User-Facing Helpers
#######################################################################

def sitepass_simple_scrape_request(
        scrape_entity: SitepassScrapeEntity,
        url: str
    ) -> requests.Response:

    headers = scrape_entity.headers
    if scrape_entity.create_headers:
        headers = scrape_entity.create_headers(scrape_entity)
    return requests.get(
        url=url,
        headers=headers,
        cookies=_get_sitepass_creds(scrape_entity)
    )

#######################################################################
# Orcha Module Classes
#######################################################################

class SitepassScrapeEntity(RestEntity):
    def __init__(
            self,
            module_idk: str,
            description: str,
            user_name: str,
            password: str,
            client_ids: list[int],
            base_url: str = 'https://app.mysitepass.com/wms/api/v1',
            headers: dict | None = None,
        ):

        self.client_ids = client_ids

        super().__init__(
            module_idk=module_idk,
            description=description,
            url=base_url,
            headers=headers or {
                "accept": "application/json, text/plain, */*",
                "accept-language": "en-US,en;q=0.9",
                "cache-control": "no-cache",
                "content-type": "application/json;charset=UTF-8",
                "pragma": "no-cache",
                "sec-ch-ua": "\"Chromium\";v=\"124\", \"Microsoft Edge\";v=\"124\"",
                "sec-ch-ua-mobile": "?0",
                "sec-ch-ua-platform": "\"Windows\"",
                "sec-fetch-dest": "empty",
                "sec-fetch-mode": "cors",
                "sec-fetch-site": "same-origin"
            },
            create_cookies=_get_sitepass_creds,
            user_name=user_name,
            password=password
        )


class SitepassApiEntity(RestEntity):
    def __init__(
            self,
            module_idk: str,
            description: str,
            api_key: str,
            base_url: str = 'https://api.app.mysitepass.com/external/v1',
            headers: dict | None = None,
        ):

        auth_headers = headers or {}
        auth_headers['x-api-key'] = api_key

        self.api_key = api_key

        super().__init__(
            module_idk=module_idk,
            description=description,
            url=base_url,
            headers=auth_headers,
            user_name='',
            password=''
        )


class SitepassWorderDetailsSource(PythonSource):
    def __init__(
            self,
            module_idk: str,
            description: str,
            api_entity: SitepassApiEntity,
        ):
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=api_entity,
            function=_get_workers
    )


class SitepassTeamMembersSource(PythonSource):
    def __init__(
            self,
            module_idk: str,
            description: str,
            api_entity: SitepassApiEntity,
        ):
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=api_entity,
            function=_get_team_members
    )


class SitepassVisitsSource(RestSource):
    def __init__(
            self,
            module_idk: str,
            description: str,
            scrape_entity: SitepassScrapeEntity,
        ):
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=scrape_entity,
            sub_path='vms/visits',
            query_params=None,
            request_type='POST',
            postprocess=lambda response: pd.DataFrame(response.json()['data']),
            request_data={
                '$currentPage': 1,
                'view': ['list'],
                'limit': '1000',
                'sortBy': 'checkIn.checkInEndTime',
                'sortOrder': 'desc',
                'checkInDate': {'dateRange':'LAST_2_MONTHS'},
                'nextindex': 0
            }
    )

class _SitepassWorkflowPathLookup(TypedDict):
    WORKER_ID: str
    STEP_ID: str
    CLIENT_ID: str


class _SitepassWorkflowPostprocessArgs(TypedDict):
    output_folder: str


class SitepassTeamMemberWorkflowStepSource(RestSource[_SitepassWorkflowPathLookup, _SitepassWorkflowPostprocessArgs]):
    def __init__(
            self,
            module_idk: str,
            description: str,
            scrape_entity: SitepassScrapeEntity,
            output_folder: str | None = None
        ):
        pp_args = None
        if output_folder:
            pp_args = _SitepassWorkflowPostprocessArgs(output_folder=output_folder)
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=scrape_entity,
            sub_path='/workers/{WORKER_ID}/steps/{STEP_ID}?client={CLIENT_ID}',
            query_params=None,
            request_type='GET',
            postprocess=_get_worker_workflow_step,
            postprocess_kwargs=pp_args
        )


class SitepassContractorsSource(RestSource):
    def __init__(
            self,
            module_idk: str,
            description: str,
            api_entity: SitepassApiEntity,
        ):
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=api_entity,
            sub_path='contractors',
            query_params={'limit': '1000'},
            request_type='GET',
            postprocess=lambda response: pd.DataFrame(response.json()['data'])
    )


def _get_worker_workflow_step(
        response: requests.Response,
        output_folder: str | None = None
    ) -> pd.DataFrame:

    class Resources(TypedDict):
        resource_id: int
        file_name: str
        file_size_in_kb: int
        file_type: str
        created: int

    class FieldData(TypedDict):
        field_id: str
        field_type: str
        value: str | None
        resources: list[Resources]

    def _process_field(subsection_id: str, field_group: dict) -> FieldData:
        field_type = field_group.get('type', '')
        field_id = field_group.get('id', '')

        if field_type == 'wmsDate' or field_type == 'wmsExpiryDate':
            values = field_group.get('values', [])
            value = values[0] if values else None
            return FieldData(
                field_id=field_id,
                field_type=field_type,
                value=value,
                resources=[]
            )
        elif field_type == 'wmsFile':
            resources_list: list[Resources] = []
            resources = field_group.get('resources', [])
            for res in resources:
                resource_info = res.get('resource', {})
                res_url = resource_info.get('downloadUrl', '')
                if res_url and output_folder is not None:
                    # Download the file bytes
                    file_response = requests.get(res_url)
                    if file_response.status_code == 200:
                        folder_path = f'{output_folder}/{worker_id}/{step_id}/{subsection_id}'
                        folder_path = folder_path.replace('//', '/')
                        os.makedirs(folder_path, exist_ok=True)
                        if 'resourceId' not in resource_info:
                            raise ValueError('No resourceId in resource info')
                        if 'fileName' not in resource_info:
                            raise ValueError('No fileName in resource info')
                        res_id = resource_info['resourceId']
                        file_name = resource_info['fileName']
                        file_extension = os.path.splitext(file_name)[1]
                        with open(f'{folder_path}/{res_id}{file_extension}', 'wb') as f:
                            f.write(file_response.content)
                    else:
                        raise FileNotFoundError(
                            f'Failed to download resource file from: {res_url}' +
                            f' For field ID: {field_id}'
                        )
                resource = Resources(
                    resource_id=resource_info['resourceId'],
                    file_name=resource_info.get('fileName', ''),
                    file_size_in_kb=resource_info.get('fileSizeKb', 0),
                    file_type=resource_info.get('fileType', ''),
                    created=resource_info.get('created', 0)
                )
                resources_list.append(resource)
            return FieldData(
                field_id=field_id,
                field_type=field_type,
                value=None,
                resources=resources_list
            )
        elif field_type in ['ui-select-single-search']:
            values = field_group.get('values', [])
            value_id_map = field_group.get('valueIdMap', {})
            value = None
            if values:
                value_key = str(values[0])
                value = value_id_map.get(value_key, value_key)
            return FieldData(
                field_id=field_id,
                field_type=field_type,
                value=value,
                resources=[]
            )
        elif field_type == 'input':
            values = field_group.get('values', [])
            value = values[0] if values else None
            return FieldData(
                field_id=field_id,
                field_type=field_type,
                value=value,
                resources=[]
            )
        else:
            raise ValueError(f'Unsupported field type: {field_type}')

    url = response.url
    worker_id = url.split('/')[-3]
    step_id = url.split('/')[-1].split('?')[0]

    form = response.json()
    # Inelegent type hinting of the structure
    step_model: dict[str, dict[str, list[dict]]] = form.get('model', {})
    model_sections = step_model.get('sections', {})

    rows = []

    for section_id, subsections in model_sections.items():
        for subsection in subsections:
            subsection_id = subsection.get('id', '')
            subsection_status = subsection.get('status', '')
            fieldGroups: list[dict] = subsection.get('fieldGroup', [])
            for field_group in fieldGroups:
                try:
                    field_info = _process_field(subsection_id, field_group)
                    rows.append({
                        'worker_id': worker_id,
                        'step_id': step_id,
                        'section_id': section_id,
                        'subsection_id': subsection_id,
                        'subsection_status': subsection_status,
                        'field_id': field_info['field_id'],
                        'field_type': field_info['field_type'],
                        'field_value': field_info['value'],
                        'field_resources': field_info['resources']
                    })
                except FileNotFoundError as fnf_error:
                    raise fnf_error
                except Exception as e:
                    print(f'Error processing field {field_group.get("id", "")}: {e}')
                    print(f'For worker {worker_id}, step {step_id}, subsection {subsection_id}')
                    raise e


    return pd.DataFrame(rows)


#######################################################################
# Action Steps
#######################################################################
# Action steps are a separate concept to workflow steps; they hang off
# /workers/{id}/action/steps rather than /workers/{id}/steps and their
# forms are typed ACTION_FORM rather than WORKFLOW_STEP_FORM. The two id
# spaces overlap but are unrelated: step 77 is 'Audiometric Tests' as an
# action step, and 'Understanding Timesheeting' as a workflow step.
# The external API does not expose action steps at all, so the scrape
# entity is the only way to reach them.

ACTION_STEP_COLUMNS = [
    'worker_id', 'action_step_id', 'form_key', 'form_title',
    'section_key', 'section_name', 'subsection_id', 'subsection_status',
    'field_key', 'field_id', 'field_name', 'field_type', 'field_value',
    'field_resources'
]

# Types seen on action forms. Unknown types are read as a plain value
# rather than raising, see _get_action_step.
_ACTION_STEP_KNOWN_TYPES = {
    'wmsDate', 'wmsExpiryDate', 'wmsTextarea', 'wmsCheckbox', 'wmsFile',
    'wmsInput', 'input', 'wmsRichDescription', 'wmsVideo',
    'ui-select-single-search',
}


@dataclass
class _ActionFormField():
    """A field as declared in the form structure, rather than its value"""
    field_key: str
    field_type: str
    label: str | None
    section_key: str | None
    section_name: str | None


def _flatten_action_form_structure(
        fields: list[dict],
        section_key: str | None = None,
        section_name: str | None = None,
        flat: dict[str, _ActionFormField] | None = None
    ) -> dict[str, _ActionFormField]:
    """
    The model only carries fieldKeys, so the structure has to be walked to
    resolve labels. Fields nest under wmsSection wrappers, and repeatable
    sections nest their row template again under templateOptions.fields.
    Returns a fieldKey -> _ActionFormField lookup.
    """
    if flat is None:
        flat = {}

    for node in fields or []:
        t_opts = node.get('templateOptions', {}) or {}
        key = node.get('key')
        node_type = node.get('type')

        cur_key = section_key
        cur_name = section_name
        if node.get('wrapper') == 'wmsSection':
            cur_key = str(key) if key is not None else section_key
            cur_name = t_opts.get('label', section_name)

        if key is not None and node_type is not None:
            flat[str(key)] = _ActionFormField(
                field_key=str(key),
                field_type=node_type,
                label=t_opts.get('label'),
                section_key=cur_key,
                section_name=cur_name
            )

        _flatten_action_form_structure(node.get('fieldGroup', []), cur_key, cur_name, flat)
        _flatten_action_form_structure(t_opts.get('fields', []), cur_key, cur_name, flat)

    return flat


def _get_action_step_groups(response: requests.Response) -> pd.DataFrame:
    """
    Flatten the action step catalogue for a worker into one row per action
    step. Use this to discover action step ids rather than hardcoding them.
    """
    body = response.json()
    groups = body.get('data', body) if isinstance(body, dict) else body
    worker_id = response.url.split('/')[-3]

    rows = []
    for group in groups or []:
        for step in group.get('actionSteps', []) or []:
            form = step.get('form', {}) or {}
            rows.append({
                'worker_id': worker_id,
                'action_step_group_id': group.get('id'),
                'action_step_group_name': group.get('name'),
                'action_step_group_enabled': group.get('enabled'),
                'action_step_id': step.get('id'),
                'action_step_name': step.get('name'),
                'action_step_enabled': step.get('enabled'),
                'form_key': form.get('key'),
                'form_title': form.get('title'),
                'form_description': form.get('description'),
                'visible_to_entity': step.get('visibleToEntity'),
                'visible_to_contractor_admin': step.get('visibleToContractorAdmin'),
            })

    return pd.DataFrame(rows)


def _get_action_step_resources(
        field: dict,
        output_folder: str | None,
        worker_id,
        action_step_id,
        subsection_id
    ) -> list[dict]:

    resources: list[dict] = []
    for res in field.get('resources', []) or []:
        info = res.get('resource', {}) or {}
        res_url = info.get('downloadUrl', '')
        if res_url and output_folder is not None:
            file_response = requests.get(res_url)
            if file_response.status_code != 200:
                raise FileNotFoundError(
                    f'Failed to download resource file from: {res_url}' +
                    f' For field key: {field.get("key")}'
                )
            folder_path = f'{output_folder}/{worker_id}/{action_step_id}/{subsection_id}'
            folder_path = folder_path.replace('//', '/')
            os.makedirs(folder_path, exist_ok=True)
            if 'resourceId' not in info:
                raise ValueError('No resourceId in resource info')
            if 'fileName' not in info:
                raise ValueError('No fileName in resource info')
            file_extension = os.path.splitext(info['fileName'])[1]
            with open(f'{folder_path}/{info["resourceId"]}{file_extension}', 'wb') as f:
                f.write(file_response.content)
        resources.append({
            'resource_id': info.get('resourceId'),
            'file_name': info.get('fileName', ''),
            'file_size_in_kb': info.get('fileSizeKb', 0),
            'file_type': info.get('fileType', ''),
            'created': info.get('created', 0),
            'url': res_url,
        })

    return resources


def _get_action_step(
        response: requests.Response,
        output_folder: str | None = None,
        strict: bool = False
    ) -> pd.DataFrame:
    """
    Parse an ACTION_FORM into one row per field, with labels resolved from
    the form structure.

    Sections are repeatable, so a worker can hold several rows for the same
    action step (e.g. one per audiometric test). subsection_id identifies
    the row. A worker with no records returns an empty frame rather than
    raising, as model.sections is simply empty.

    #### Args:
    - output_folder: if set, wmsFile resources are downloaded to
      {output_folder}/{worker_id}/{action_step_id}/{subsection_id}
    - strict: raise on a field type not in _ACTION_STEP_KNOWN_TYPES rather
      than reading it as a plain value
    """
    form = response.json()
    form = form.get('data', form) if isinstance(form, dict) else form

    model = form.get('model', {}) or {}
    context = model.get('context', {}) or {}
    form_context = context.get('wmsFormContext', {}) or {}

    worker_id = context.get('accountId')
    action_step_id = form_context.get('contextPrimId')
    # Fall back to the url if the form doesn't carry its own context
    if worker_id is None or action_step_id is None:
        url_parts = response.url.split('/')
        worker_id = worker_id or url_parts[-4]
        action_step_id = action_step_id or url_parts[-1].split('?')[0]

    structure = _flatten_action_form_structure(form.get('fields', []))
    sections = model.get('sections', {}) or {}

    rows = []
    for section_key, subsections in sections.items():
        for subsection in subsections:
            subsection_id = subsection.get('id')
            for field in subsection.get('fieldGroup', []) or []:
                field_key = str(field.get('key'))
                s_field = structure.get(field_key)
                field_type = field.get('type')
                if field_type is None and s_field is not None:
                    field_type = s_field.field_type

                values = field.get('values', []) or []
                value = values[0] if values else None
                resources: list[dict] = []

                if field_type == 'wmsFile':
                    value = None
                    resources = _get_action_step_resources(
                        field, output_folder, worker_id, action_step_id, subsection_id
                    )
                else:
                    value_id_map = field.get('valueIdMap') or {}
                    if value_id_map and value is not None:
                        value = value_id_map.get(str(value), value)
                    if field_type not in _ACTION_STEP_KNOWN_TYPES:
                        # Deliberately unlike _get_worker_workflow_step, which
                        # raises. A new field type on one worker shouldn't stop
                        # a sweep over the whole team.
                        if strict:
                            raise ValueError(f'Unsupported action step field type: {field_type}')
                        print(
                            f'Unknown action step field type {field_type!r} on field '
                            f'{field_key} (worker {worker_id}, action step {action_step_id}), '
                            'reading as a plain value'
                        )

                rows.append({
                    'worker_id': worker_id,
                    'action_step_id': action_step_id,
                    'form_key': form.get('key'),
                    'form_title': form.get('title'),
                    'section_key': section_key,
                    'section_name': s_field.section_name if s_field else None,
                    'subsection_id': subsection_id,
                    'subsection_status': subsection.get('status'),
                    'field_key': field_key,
                    'field_id': field.get('id'),
                    'field_name': s_field.label if s_field else None,
                    'field_type': field_type,
                    'field_value': value,
                    'field_resources': resources,
                })

    return pd.DataFrame(rows, columns=ACTION_STEP_COLUMNS)


class _SitepassActionStepGroupsPathLookup(TypedDict):
    WORKER_ID: str
    CLIENT_ID: str


class _SitepassActionStepPathLookup(TypedDict):
    WORKER_ID: str
    ACTION_STEP_ID: str
    CLIENT_ID: str


class _SitepassActionStepPostprocessArgs(TypedDict, total=False):
    output_folder: str
    strict: bool


class SitepassActionStepGroupsSource(
        RestSource[_SitepassActionStepGroupsPathLookup, dict]
    ):
    """
    The action step catalogue for a worker; one row per action step.
    Returns the ids needed by SitepassActionStepSource.
    """
    def __init__(
            self,
            module_idk: str,
            description: str,
            scrape_entity: SitepassScrapeEntity,
        ):
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=scrape_entity,
            sub_path='/workers/{WORKER_ID}/action/steps?client={CLIENT_ID}&view=MY_TEAM',
            query_params=None,
            request_type='GET',
            postprocess=_get_action_step_groups,
    )


class SitepassActionStepSource(
        RestSource[_SitepassActionStepPathLookup, _SitepassActionStepPostprocessArgs]
    ):
    """
    A single action step form for a single worker; one row per field.
    Action step ids come from SitepassActionStepGroupsSource.
    """
    def __init__(
            self,
            module_idk: str,
            description: str,
            scrape_entity: SitepassScrapeEntity,
            output_folder: str | None = None,
            strict: bool = False,
        ):
        pp_args = _SitepassActionStepPostprocessArgs(strict=strict)
        if output_folder:
            pp_args['output_folder'] = output_folder
        super().__init__(
            module_idk=module_idk,
            description=description,
            data_entity=scrape_entity,
            sub_path='/workers/{WORKER_ID}/action/steps/{ACTION_STEP_ID}?client={CLIENT_ID}',
            query_params=None,
            request_type='GET',
            postprocess=_get_action_step,
            postprocess_kwargs=pp_args
    )
