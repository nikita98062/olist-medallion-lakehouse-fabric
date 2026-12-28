#!/usr/bin/env python
# coding: utf-8

# ## setup_check
# 
# New notebook

# In[1]:


files = notebookutils.fs.ls("Files/Raw_Dataset/Brazilian E-Commerce Public Dataset by Olist")
for f in files:
    print(f.name, "|", f.path)


# In[2]:


base = "Files/Raw_Dataset/Brazilian E-Commerce Public Dataset by Olist"

for f in notebookutils.fs.ls(base):
    print(f.name, "-", round(f.size / 1024 / 1024, 2), "MB")

df = spark.read.option("header", True).csv(f"{base}/olist_orders_dataset.csv")
print("Rows:", df.count())
df.show(5, truncate=False)


# In[ ]:




