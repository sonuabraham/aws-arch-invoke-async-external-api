#!/usr/bin/env python3

try:
    import async_external_api_handler.iam_roles as iam_mod
    print('Import successful')
    print('Available attributes:', [x for x in dir(iam_mod) if not x.startswith('_')])
    
    if hasattr(iam_mod, 'IAMRolesAndPolicies'):
        print('IAMRolesAndPolicies class found')
    else:
        print('IAMRolesAndPolicies class NOT found')
        
except Exception as e:
    print(f'Import failed: {e}')
    import traceback
    traceback.print_exc()