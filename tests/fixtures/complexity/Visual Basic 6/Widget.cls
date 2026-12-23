VERSION 1.0 CLASS
BEGIN
  MultiUse = -1  'True
END
Attribute VB_Name = "Widget"
Option Explicit

Private mCount As Long

Public Sub Go()
    mCount = Twice(mCount)
    Helper
End Sub

Private Sub Helper()
    mCount = mCount + 1
End Sub

Public Property Get Count() As Long
    Count = mCount
End Property
