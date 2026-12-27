import tkinter as tk
from tkinter import ttk
from pathlib import Path
import os
from configure_rpc_local import normalize_key,save_keys

root=tk.Tk()
root.title('ARES — Helius RPC setup')
root.geometry('540x260')
root.resizable(False,False)
root.attributes('-topmost',True)
frame=ttk.Frame(root,padding=24)
frame.pack(fill='both',expand=True)
ttk.Label(frame,text='Configure Helius Mainnet RPC',font=('Segoe UI',15,'bold')).pack(anchor='w')
ttk.Label(frame,text='Paste API key or full Mainnet RPC URL. Input remains hidden.',wraplength=485).pack(anchor='w',pady=(7,16))
entry=ttk.Entry(frame,show='*',font=('Segoe UI',12))
entry.pack(fill='x',ipady=6)
entry.focus_set()
status=tk.StringVar(value='')

def paste():
    try:
        value=root.clipboard_get()
    except tk.TclError:
        status.set('Clipboard is empty. Copy the key or RPC URL from Helius.');return
    entry.delete(0,'end');entry.insert(0,value);status.set('Pasted. Click Save.');entry.focus_set()

def save():
    value=entry.get().strip().strip('"\'')
    if not value:
        status.set('Nothing entered. Copy the key and click Paste.');return
    try:
        key=normalize_key(value)
        path=Path(os.environ.get('LOCALAPPDATA') or Path.home()/'.config')/'ARES'/'rpc.json'
        save_keys(path,[key])
    except ValueError:
        status.set('Wrong format. Copy the API key or full Mainnet HTTPS RPC URL.');return
    except OSError:
        status.set('Cannot write local settings. Please tell the assistant.');return
    entry.delete(0,'end');entry.config(state='disabled');save_button.config(state='disabled');paste_button.config(state='disabled')
    status.set('Saved successfully. You can close this window.')

buttons=ttk.Frame(frame);buttons.pack(fill='x',pady=12)
paste_button=ttk.Button(buttons,text='Paste',command=paste);paste_button.pack(side='left')
save_button=ttk.Button(buttons,text='Save',command=save);save_button.pack(side='right')
ttk.Label(frame,textvariable=status,wraplength=485).pack(anchor='w')
root.bind('<Return>',lambda _event:save())
root.after(50,lambda:root.focus_force())
root.mainloop()