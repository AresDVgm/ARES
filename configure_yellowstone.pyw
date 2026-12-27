import tkinter as tk
from tkinter import ttk
from yellowstone_credentials import save_token,valid_token

root=tk.Tk()
root.title('ARES | Save Yellowstone securely')
root.geometry('550x220')
root.resizable(False,False)
root.attributes('-topmost',True)
panel=ttk.Frame(root,padding=20);panel.pack(fill='both',expand=True)
ttk.Label(panel,text='PublicNode / Allnodes token',font=('Segoe UI',14)).pack(anchor='w')
ttk.Label(panel,text='Encrypted by Windows for this account only. Not stored in ARES source.').pack(anchor='w',pady=(8,8))
entry=ttk.Entry(panel,show='*');entry.pack(fill='x')
status=ttk.Label(panel,text='Paste the token and save if you want to enable the live stream.');status.pack(anchor='w',pady=(10,5))

def paste():
    try:token=root.clipboard_get().strip()
    except tk.TclError:
        status.configure(text='Clipboard is empty. Copy the token first.');return
    entry.delete(0,'end');entry.insert(0,token)
    status.configure(text='Token pasted (hidden).')

def save():
    token=entry.get().strip()
    if not valid_token(token):
        status.configure(text='Invalid token format. Paste the token only.');return
    try:save_token(token)
    except (OSError,ValueError):
        status.configure(text='Windows could not save the protected credential.');return
    entry.delete(0,'end');entry.configure(state='disabled');button.configure(state='disabled')
    status.configure(text='Encrypted credential saved. ARES must be restarted to use it.')
    ttk.Button(panel,text='Close',command=root.destroy).pack(side='right')

button=ttk.Button(panel,text='Save encrypted token',command=save);button.pack(side='right')
ttk.Button(panel,text='Paste',command=paste).pack(side='left')
entry.bind('<Control-v>',lambda event:(paste(),'break')[1])
root.after(200,entry.focus_force)
root.mainloop()

